//! Insertion-ordered map with O(1) average lookup, built purely on `std`.
//!
//! GraphQL preserves field order in schemas, input objects, and execution
//! response objects while requiring fast lookup by name. [`OrderedMap`] keeps
//! small maps in a contiguous `Vec<(K, V)>` for cache-friendly ordered
//! iteration, promotes large maps (`> 12` entries) to a compact open-addressed
//! hash index, and supports copy-on-write shared slices and inline zero-copy
//! field projections so cloning and projecting immutable GraphQL objects
//! avoids per-field heap allocations.

use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, OnceLock};

/// Small-map linear scan threshold before allocating a hash index.
pub(crate) const INDEX_THRESHOLD: usize = 12;

/// Maximum number of entries in an inline zero-copy [`MapRepr::Projected`] view.
///
/// 7 `u8` indices + 1 `u8` length = 8 bytes; paired with `Arc<[(K, V)]>` (16 B)
/// this matches `Vec<(K, V)>` (24 B) so [`OrderedMap`] stays 32 bytes.
pub(crate) const PROJECTED_INLINE_CAP: usize = 7;

/// Sentinel value marking an empty slot in [`HashIndex`].
const EMPTY_SLOT: usize = usize::MAX;

/// Flat open-addressed linear-probing hash table mapping `hash -> entry_idx`.
///
/// Uses a single contiguous allocation (zero per-bucket `Vec` allocations and
/// zero `SipHash` overhead) with power-of-two capacity and <= 70% load factor.
#[derive(Clone)]
struct HashIndex {
    slots: Vec<(u64, usize)>,
    mask: usize,
}

impl HashIndex {
    fn with_capacity(entry_count: usize) -> Self {
        let min_slots = ((entry_count.saturating_mul(10)) / 7).saturating_add(1);
        let cap = min_slots.max(16).next_power_of_two();
        Self {
            slots: vec![(0, EMPTY_SLOT); cap],
            mask: cap - 1,
        }
    }

    #[inline]
    fn needs_grow(&self, next_entry_count: usize) -> bool {
        next_entry_count.saturating_mul(10) > self.slots.len().saturating_mul(7)
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn insert_slot(&mut self, hash: u64, entry_idx: usize) {
        let mut pos = (hash as usize) & self.mask;
        loop {
            if self.slots[pos].1 == EMPTY_SLOT {
                self.slots[pos] = (hash, entry_idx);
                return;
            }
            pos = (pos + 1) & self.mask;
        }
    }
}

#[derive(Clone)]
struct HashedMap<K, V> {
    entries: Vec<(K, V)>,
    index: HashIndex,
    seed: u64,
    secret: u64,
}

impl<K: Eq + Hash, V> HashedMap<K, V> {
    fn from_entries(entries: Vec<(K, V)>) -> Self {
        let [seed, secret] = process_secret();
        let mut index = HashIndex::with_capacity(entries.capacity().max(entries.len()));
        for (i, (k, _)) in entries.iter().enumerate() {
            index.insert_slot(hash_key(k, seed, secret), i);
        }
        Self {
            entries,
            index,
            seed,
            secret,
        }
    }

    fn rebuild_index(&mut self) {
        let mut table = HashIndex::with_capacity(self.entries.capacity().max(self.entries.len()));
        for (i, (k, _)) in self.entries.iter().enumerate() {
            table.insert_slot(hash_key(k, self.seed, self.secret), i);
        }
        self.index = table;
    }

    #[allow(clippy::cast_possible_truncation)]
    #[inline]
    fn find_index<Q>(&self, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let h = hash_key(key, self.seed, self.secret);
        let mut pos = (h as usize) & self.index.mask;
        loop {
            let (slot_h, idx) = self.index.slots[pos];
            if idx == EMPTY_SLOT {
                return None;
            }
            if slot_h == h && self.entries[idx].0.borrow() == key {
                return Some(idx);
            }
            pos = (pos + 1) & self.index.mask;
        }
    }
}

/// Shared-keys representation holding an immutable `Arc<[K]>` key slice shared
/// across homogeneous response objects paired with a per-object `Vec<V>`.
///
/// Invariant: `values.len() <= keys.len() <= INDEX_THRESHOLD`, and keys in
/// `keys[..values.len()]` are distinct.
#[derive(Clone)]
struct KeyedValuesMap<K, V> {
    keys: Arc<[K]>,
    values: Vec<V>,
}

/// Internal storage representation for [`OrderedMap`].
///
/// Invariants:
/// - `Linear(v)` holds `v.len() <= INDEX_THRESHOLD`.
/// - `Hashed(h)` holds `h.entries.len() > INDEX_THRESHOLD` and every index
///   `0..h.entries.len()` appears exactly once in `h.index`.
/// - `SharedSlice { data, start, end }` satisfies `start <= end <= data.len()`
///   and `end - start <= INDEX_THRESHOLD`.
/// - `Projected { data, indices, len }` satisfies `len <= PROJECTED_INLINE_CAP`
///   and every `indices[i]` (`i < len`) is `< data.len()`.
/// - `KeyedValues(kv)` satisfies `kv.values.len() <= kv.keys.len() <= INDEX_THRESHOLD`.
enum MapRepr<K, V> {
    Linear(Vec<(K, V)>),
    Hashed(Box<HashedMap<K, V>>),
    SharedSlice {
        data: Arc<[(K, V)]>,
        start: u32,
        end: u32,
    },
    Projected {
        data: Arc<[(K, V)]>,
        indices: [u8; PROJECTED_INLINE_CAP],
        len: u8,
    },
    KeyedValues(Box<KeyedValuesMap<K, V>>),
}

impl<K: Clone, V: Clone> Clone for MapRepr<K, V> {
    #[inline]
    fn clone(&self) -> Self {
        match self {
            Self::Linear(v) => Self::Linear(v.clone()),
            Self::Hashed(h) => Self::Hashed(h.clone()),
            Self::SharedSlice { data, start, end } => Self::SharedSlice {
                data: Arc::clone(data),
                start: *start,
                end: *end,
            },
            Self::Projected { data, indices, len } => Self::Projected {
                data: Arc::clone(data),
                indices: *indices,
                len: *len,
            },
            Self::KeyedValues(kv) => Self::KeyedValues(kv.clone()),
        }
    }
}

/// Insertion-ordered map preserving entry order with fast lookup.
pub struct OrderedMap<K, V> {
    repr: MapRepr<K, V>,
}

impl<K: Clone, V: Clone> Clone for OrderedMap<K, V> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            repr: self.repr.clone(),
        }
    }
}

impl<K, V> Default for OrderedMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: fmt::Debug, V: fmt::Debug> fmt::Debug for OrderedMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for OrderedMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (self.try_as_slice(), other.try_as_slice()) {
            (Some(a), Some(b)) => a == b,
            _ => self.iter().eq(other.iter()),
        }
    }
}

impl<K: Eq, V: Eq> Eq for OrderedMap<K, V> {}

/// Fast inline string equality avoiding `libc::memcmp` PLT calls for short
/// GraphQL identifiers (`<= 16` bytes), testing the common `<= 8` byte case
/// first so tight inner loops over short field names take a single branch.
#[inline]
pub(crate) fn fast_str_eq(a: &str, b: &str) -> bool {
    let (ab, bb) = (a.as_bytes(), b.as_bytes());
    let len = ab.len();
    if len != bb.len() {
        return false;
    }
    if len <= 8 {
        if let (Some(&a0), Some(&a1), Some(&b0), Some(&b1)) = (
            ab.first_chunk::<4>(),
            ab.last_chunk::<4>(),
            bb.first_chunk::<4>(),
            bb.last_chunk::<4>(),
        ) {
            return ((u32::from_ne_bytes(a0) ^ u32::from_ne_bytes(b0))
                | (u32::from_ne_bytes(a1) ^ u32::from_ne_bytes(b1)))
                == 0;
        }
        if len >= 2 {
            return ab[0] == bb[0] && ab[1] == bb[1] && ab[len - 1] == bb[len - 1];
        }
        return len == 0 || ab[0] == bb[0];
    }
    fast_str_eq_long(ab, bb)
}

#[cold]
#[inline(never)]
fn fast_str_eq_long(ab: &[u8], bb: &[u8]) -> bool {
    if ab.len() <= 16
        && let (Some(&a0), Some(&a1), Some(&b0), Some(&b1)) = (
            ab.first_chunk::<8>(),
            ab.last_chunk::<8>(),
            bb.first_chunk::<8>(),
            bb.last_chunk::<8>(),
        )
    {
        return ((u64::from_ne_bytes(a0) ^ u64::from_ne_bytes(b0))
            | (u64::from_ne_bytes(a1) ^ u64::from_ne_bytes(b1)))
            == 0;
    }
    ab == bb
}

/// Per-process random seed and odd multiplier derived once from `RandomState`.
#[inline]
fn process_secret() -> [u64; 2] {
    static SECRET: OnceLock<[u64; 2]> = OnceLock::new();
    *SECRET.get_or_init(|| {
        let state = RandomState::new();
        let s0 = state.hash_one(0x517c_c1b7_2722_0a95_u64);
        let s1 = state.hash_one(0x94d0_49bb_1331_11eb_u64) | 1;
        [s0, s1]
    })
}

/// Fast, seeded word-at-a-time 64-bit hash used only for the internal bucket
/// index. Iteration order always follows `entries`, never hash order.
#[inline]
fn hash_key<Q: Hash + ?Sized>(key: &Q, seed: u64, secret: u64) -> u64 {
    let mut hasher = FastHasher {
        state: seed,
        secret,
    };
    key.hash(&mut hasher);
    hasher.finish()
}

struct FastHasher {
    state: u64,
    secret: u64,
}

const LEN_MIX: u64 = 0x9e37_79b9_7f4a_7c15;

#[inline]
const fn folded_mul(a: u64, b: u64) -> u64 {
    let wide = (a as u128).wrapping_mul(b as u128);
    #[allow(clippy::cast_possible_truncation)]
    let lo = wide as u64;
    let hi = (wide >> 64) as u64;
    lo ^ hi
}

impl FastHasher {
    #[inline]
    fn mix_u64(&mut self, word: u64) {
        self.state = folded_mul(self.state ^ word, self.secret);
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
        self.state ^= (len as u64).wrapping_mul(LEN_MIX);

        if len <= 16 {
            if len >= 8 {
                let lo = u64::from_ne_bytes(bytes[..8].try_into().expect("head 8 bytes"));
                let hi = u64::from_ne_bytes(bytes[len - 8..].try_into().expect("tail 8 bytes"));
                self.state = folded_mul(self.state ^ lo, self.secret ^ hi);
            } else if len >= 4 {
                let head = u32::from_ne_bytes(bytes[..4].try_into().expect("head 4 bytes"));
                let tail = u32::from_ne_bytes(bytes[len - 4..].try_into().expect("tail 4 bytes"));
                let word = u64::from(head) | (u64::from(tail) << 32);
                self.mix_u64(word);
            } else if len > 0 {
                let word = u64::from(bytes[0])
                    | (u64::from(bytes[len >> 1]) << 8)
                    | (u64::from(bytes[len - 1]) << 16);
                self.mix_u64(word);
            } else {
                self.mix_u64(0);
            }
            return;
        }

        let (words, rest) = bytes.as_chunks::<8>();
        for &word in words {
            self.mix_u64(u64::from_ne_bytes(word));
        }
        if !rest.is_empty() {
            let tail = u64::from_ne_bytes(bytes[len - 8..].try_into().expect("tail 8 bytes"));
            self.mix_u64(tail);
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
        self.mix_u64(hi);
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

/// Borrowed view over an [`OrderedMap`]'s entries for tight serialization loops.
pub(crate) enum MapEntriesView<'a, K, V> {
    Slice(&'a [(K, V)]),
    Projected {
        data: &'a [(K, V)],
        indices: &'a [u8],
    },
    KeyedValues {
        keys: &'a [K],
        values: &'a [V],
    },
}

/// Single-dispatch mutable access to an [`OrderedMap`] for hot all-leaf execution.
pub(crate) enum LeafMapAccess<'a, K, V> {
    Owned(&'a mut Vec<(K, V)>),
    UniqueShared {
        slice: &'a mut [(K, V)],
        start: u32,
        end: &'a mut u32,
    },
    ReadOnlyShared {
        data: &'a [(K, V)],
        start: usize,
        end: usize,
    },
    Other,
}

/// Borrowing iterator over `(&K, &V)` pairs of an [`OrderedMap`] in insertion order.
pub struct Iter<'a, K, V> {
    inner: IterInner<'a, K, V>,
}

enum IterInner<'a, K, V> {
    Slice(std::slice::Iter<'a, (K, V)>),
    Projected {
        data: &'a [(K, V)],
        indices: std::slice::Iter<'a, u8>,
    },
    KeyedValues {
        keys: std::slice::Iter<'a, K>,
        values: std::slice::Iter<'a, V>,
    },
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            IterInner::Slice(it) => it.next().map(|(k, v)| (k, v)),
            IterInner::Projected { data, indices } => {
                let &idx = indices.next()?;
                let (k, v) = &data[usize::from(idx)];
                Some((k, v))
            }
            IterInner::KeyedValues { keys, values } => Some((keys.next()?, values.next()?)),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

impl<K, V> ExactSizeIterator for Iter<'_, K, V> {
    #[inline]
    fn len(&self) -> usize {
        match &self.inner {
            IterInner::Slice(it) => it.len(),
            IterInner::Projected { indices, .. } => indices.len(),
            IterInner::KeyedValues { values, .. } => values.len(),
        }
    }
}

enum IterMutInner<'a, K, V> {
    Slice(std::slice::IterMut<'a, (K, V)>),
    KeyedValues {
        keys: std::slice::Iter<'a, K>,
        values: std::slice::IterMut<'a, V>,
    },
}

struct IterMut<'a, K, V> {
    inner: IterMutInner<'a, K, V>,
}

impl<'a, K, V> Iterator for IterMut<'a, K, V> {
    type Item = (&'a K, &'a mut V);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            IterMutInner::Slice(it) => it.next().map(|(k, v)| (&*k, v)),
            IterMutInner::KeyedValues { keys, values } => Some((keys.next()?, values.next()?)),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

impl<K, V> ExactSizeIterator for IterMut<'_, K, V> {
    #[inline]
    fn len(&self) -> usize {
        match &self.inner {
            IterMutInner::Slice(it) => it.len(),
            IterMutInner::KeyedValues { values, .. } => values.len(),
        }
    }
}

impl<K, V> OrderedMap<K, V> {
    /// Create an empty `OrderedMap`.
    pub const fn new() -> Self {
        Self {
            repr: MapRepr::Linear(Vec::new()),
        }
    }

    /// Create an empty `OrderedMap` with preallocated entry capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            repr: MapRepr::Linear(Vec::with_capacity(capacity)),
        }
    }

    /// Number of key-value pairs in the map.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.repr {
            MapRepr::Linear(v) => v.len(),
            MapRepr::Hashed(h) => h.entries.len(),
            MapRepr::SharedSlice { start, end, .. } => (*end - *start) as usize,
            MapRepr::Projected { len, .. } => usize::from(*len),
            MapRepr::KeyedValues(kv) => kv.values.len(),
        }
    }

    /// Return `true` if the map has no entries.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the entry at insertion position `index`, if in bounds.
    #[inline]
    pub fn get_index(&self, index: usize) -> Option<(&K, &V)> {
        match &self.repr {
            MapRepr::Linear(v) => v.get(index).map(|(k, v)| (k, v)),
            MapRepr::Hashed(h) => h.entries.get(index).map(|(k, v)| (k, v)),
            MapRepr::SharedSlice { data, start, end } => data[*start as usize..*end as usize]
                .get(index)
                .map(|(k, v)| (k, v)),
            MapRepr::Projected { data, indices, len } => {
                if index < usize::from(*len) {
                    let (k, v) = &data[usize::from(indices[index])];
                    Some((k, v))
                } else {
                    None
                }
            }
            MapRepr::KeyedValues(kv) => {
                let v = kv.values.get(index)?;
                Some((&kv.keys[index], v))
            }
        }
    }

    /// Iterate over `(&K, &V)` pairs in insertion order.
    #[inline]
    pub fn iter(&self) -> Iter<'_, K, V> {
        let inner = match &self.repr {
            MapRepr::Linear(v) => IterInner::Slice(v.iter()),
            MapRepr::Hashed(h) => IterInner::Slice(h.entries.iter()),
            MapRepr::SharedSlice { data, start, end } => {
                IterInner::Slice(data[*start as usize..*end as usize].iter())
            }
            MapRepr::Projected { data, indices, len } => IterInner::Projected {
                data,
                indices: indices[..usize::from(*len)].iter(),
            },
            MapRepr::KeyedValues(kv) => IterInner::KeyedValues {
                keys: kv.keys[..kv.values.len()].iter(),
                values: kv.values.iter(),
            },
        };
        Iter { inner }
    }

    /// Iterate over keys in insertion order.
    #[inline]
    pub fn keys(&self) -> impl ExactSizeIterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }

    /// Iterate over values in insertion order.
    #[inline]
    pub fn values(&self) -> impl ExactSizeIterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// Return the underlying contiguous slice of `(K, V)` pairs if this map is
    /// stored contiguously, or `None` if it is a non-contiguous projection or
    /// shared-key representation.
    #[inline]
    pub fn try_as_slice(&self) -> Option<&[(K, V)]> {
        match &self.repr {
            MapRepr::Linear(v) => Some(v.as_slice()),
            MapRepr::Hashed(h) => Some(h.entries.as_slice()),
            MapRepr::SharedSlice { data, start, end } => {
                Some(&data[*start as usize..*end as usize])
            }
            MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => None,
        }
    }

    /// Return a borrowed slice, projection, or shared-keys view for hot read loops.
    #[inline]
    pub(crate) fn entries_view(&self) -> MapEntriesView<'_, K, V> {
        match &self.repr {
            MapRepr::Linear(v) => MapEntriesView::Slice(v.as_slice()),
            MapRepr::Hashed(h) => MapEntriesView::Slice(h.entries.as_slice()),
            MapRepr::SharedSlice { data, start, end } => {
                MapEntriesView::Slice(&data[*start as usize..*end as usize])
            }
            MapRepr::Projected { data, indices, len } => MapEntriesView::Projected {
                data,
                indices: &indices[..usize::from(*len)],
            },
            MapRepr::KeyedValues(kv) => MapEntriesView::KeyedValues {
                keys: &kv.keys[..kv.values.len()],
                values: kv.values.as_slice(),
            },
        }
    }

    /// Internal contiguous-slice accessor for maps that are guaranteed never to
    /// be [`MapRepr::Projected`] (schema tables, validation tables, etc.).
    #[inline]
    pub(crate) fn as_slice(&self) -> &[(K, V)] {
        self.try_as_slice()
            .expect("as_slice called on projected OrderedMap")
    }

    /// Return the shared slice parts `(Arc, start, end)` if this map is a
    /// [`MapRepr::SharedSlice`] whose `Arc` is shared (`strong_count > 1`) or
    /// read-only.
    #[inline]
    #[allow(clippy::type_complexity)]
    pub(crate) fn as_shared_slice(&self) -> Option<(&Arc<[(K, V)]>, usize, usize)> {
        match &self.repr {
            MapRepr::SharedSlice { data, start, end } => {
                Some((data, *start as usize, *end as usize))
            }
            _ => None,
        }
    }

    /// Return `true` if cloning this map is an O(1) `Arc::clone` with zero
    /// heap allocation (`SharedSlice` or `Projected`).
    #[inline]
    pub const fn is_shared_or_projected(&self) -> bool {
        matches!(
            self.repr,
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. }
        )
    }

    /// Convert a small owned map (`1..=12` entries) into a copy-on-write shared
    /// slice so subsequent clones are O(1) reference-count bumps with zero
    /// per-entry heap allocations.
    ///
    /// Empty maps, maps already in a copy-on-write shared/projected form,
    /// shared-key maps, and large hashed maps are returned unchanged.
    #[inline]
    pub fn into_shared(self) -> Self {
        match self.repr {
            MapRepr::Linear(v) if !v.is_empty() => {
                debug_assert!(v.len() <= INDEX_THRESHOLD);
                let len = v.len();
                let data: Arc<[(K, V)]> = Arc::from(v);
                #[allow(clippy::cast_possible_truncation)]
                Self {
                    repr: MapRepr::SharedSlice {
                        data,
                        start: 0,
                        end: len as u32,
                    },
                }
            }
            _ => self,
        }
    }

    /// Clone this map into a copy-on-write shared slice when it holds
    /// `1..=12` entries, applying `map_val` to each value (allocating a single
    /// `Arc` slice with no intermediate `Vec`). Larger maps stay hashed, with
    /// `map_val` applied to each value.
    ///
    /// A map that [is already shared](Self::is_shared_or_projected) is cloned
    /// in O(1) *without* calling `map_val`, so `map_val` must only change how a
    /// value is represented, never what it means.
    #[inline]
    pub fn clone_shared_with(&self, mut map_val: impl FnMut(&V) -> V) -> Self
    where
        K: Clone,
        V: Clone,
    {
        match &self.repr {
            MapRepr::Linear(v) if !v.is_empty() => {
                debug_assert!(v.len() <= INDEX_THRESHOLD);
                let len = v.len();
                let data: Arc<[(K, V)]> =
                    v.iter().map(|(k, val)| (k.clone(), map_val(val))).collect();
                #[allow(clippy::cast_possible_truncation)]
                Self {
                    repr: MapRepr::SharedSlice {
                        data,
                        start: 0,
                        end: len as u32,
                    },
                }
            }
            MapRepr::KeyedValues(kv) if !kv.values.is_empty() => {
                let len = kv.values.len();
                let data: Arc<[(K, V)]> = kv.keys[..len]
                    .iter()
                    .zip(&kv.values)
                    .map(|(k, val)| (k.clone(), map_val(val)))
                    .collect();
                #[allow(clippy::cast_possible_truncation)]
                Self {
                    repr: MapRepr::SharedSlice {
                        data,
                        start: 0,
                        end: len as u32,
                    },
                }
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } => self.clone(),
            MapRepr::Linear(_) | MapRepr::KeyedValues(_) => Self::new(),
            MapRepr::Hashed(h) => {
                let entries: Vec<(K, V)> = h
                    .entries
                    .iter()
                    .map(|(k, val)| (k.clone(), map_val(val)))
                    .collect();
                Self {
                    repr: MapRepr::Hashed(Box::new(HashedMap {
                        entries,
                        index: h.index.clone(),
                        seed: h.seed,
                        secret: h.secret,
                    })),
                }
            }
        }
    }

    /// Construct a contiguous shared slice view over `data[start..end]`.
    #[inline]
    pub(crate) fn from_shared_slice(data: Arc<[(K, V)]>, start: u32, end: u32) -> Self {
        debug_assert!(start <= end && (end as usize) <= data.len());
        debug_assert!((end - start) as usize <= INDEX_THRESHOLD);
        Self {
            repr: MapRepr::SharedSlice { data, start, end },
        }
    }

    /// Construct an inline zero-copy projection over `data`.
    #[inline]
    pub(crate) fn from_projected(
        data: Arc<[(K, V)]>,
        indices: [u8; PROJECTED_INLINE_CAP],
        len: u8,
    ) -> Self {
        debug_assert!(usize::from(len) <= PROJECTED_INLINE_CAP);
        Self {
            repr: MapRepr::Projected { data, indices, len },
        }
    }

    /// Internal mutable slice accessor for owned (`Linear`/`Hashed`) maps whose
    /// `K`/`V` do not implement `Clone`.
    #[inline]
    pub(crate) fn as_mut_slice_owned(&mut self) -> &mut [(K, V)] {
        match &mut self.repr {
            MapRepr::Linear(v) => v.as_mut_slice(),
            MapRepr::Hashed(h) => h.entries.as_mut_slice(),
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                unreachable!("as_mut_slice_owned called on shared OrderedMap")
            }
        }
    }

    /// Narrow a `SharedSlice` view in place without touching the `Arc` refcount.
    #[inline]
    pub(crate) fn narrow_shared_slice(&mut self, new_start: u32, new_end: u32) {
        if let MapRepr::SharedSlice { data, start, end } = &mut self.repr {
            debug_assert!(new_start <= new_end && (new_end as usize) <= data.len());
            debug_assert!((new_end - new_start) as usize <= INDEX_THRESHOLD);
            *start = new_start;
            *end = new_end;
        }
    }

    /// Convert a `SharedSlice` into a `Projected` view in place, moving its
    /// `Arc` with zero atomic refcount operations.
    #[inline]
    pub(crate) fn convert_shared_to_projected(
        &mut self,
        indices: [u8; PROJECTED_INLINE_CAP],
        len: u8,
    ) {
        debug_assert!(usize::from(len) <= PROJECTED_INLINE_CAP);
        let old = std::mem::replace(&mut self.repr, MapRepr::Linear(Vec::new()));
        if let MapRepr::SharedSlice { data, .. } = old {
            self.repr = MapRepr::Projected { data, indices, len };
        }
    }

    /// Single-match classification of this map for all-leaf object execution.
    #[inline]
    pub(crate) fn leaf_access_mut(&mut self) -> LeafMapAccess<'_, K, V> {
        let is_shared = matches!(
            &self.repr,
            MapRepr::SharedSlice { data, .. }
                if Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0
        );
        if is_shared {
            let MapRepr::SharedSlice { data, start, end } = &self.repr else {
                unreachable!()
            };
            return LeafMapAccess::ReadOnlyShared {
                data,
                start: *start as usize,
                end: *end as usize,
            };
        }
        match &mut self.repr {
            MapRepr::Linear(v) => LeafMapAccess::Owned(v),
            MapRepr::SharedSlice { data, start, end } => {
                if let Some(slice) = Arc::get_mut(data) {
                    LeafMapAccess::UniqueShared {
                        slice,
                        start: *start,
                        end,
                    }
                } else {
                    LeafMapAccess::Other
                }
            }
            MapRepr::Hashed(_) | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                LeafMapAccess::Other
            }
        }
    }

    /// Remove all entries from the map.
    pub fn clear(&mut self) {
        match &mut self.repr {
            MapRepr::Linear(v) => v.clear(),
            MapRepr::Hashed(h) => {
                let mut entries = std::mem::take(&mut h.entries);
                entries.clear();
                self.repr = MapRepr::Linear(entries);
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                self.repr = MapRepr::Linear(Vec::new());
            }
        }
    }
}

impl<K: Clone, V: Clone> OrderedMap<K, V> {
    /// Materialize a `SharedSlice`, `Projected`, or `KeyedValues`
    /// representation into a mutable `Linear` `Vec` (preserving insertion
    /// order).
    #[cold]
    #[inline(never)]
    fn materialize_shared(&mut self) {
        let old = std::mem::replace(&mut self.repr, MapRepr::Linear(Vec::new()));
        let entries: Vec<(K, V)> = match old {
            MapRepr::Linear(v) => v,
            MapRepr::Hashed(h) => {
                self.repr = MapRepr::Hashed(h);
                return;
            }
            MapRepr::SharedSlice { data, start, end } => {
                data[start as usize..end as usize].to_vec()
            }
            MapRepr::Projected { data, indices, len } => indices[..usize::from(len)]
                .iter()
                .map(|&i| data[usize::from(i)].clone())
                .collect(),
            MapRepr::KeyedValues(kv) => {
                let KeyedValuesMap { keys, values } = *kv;
                keys.iter().cloned().zip(values).collect()
            }
        };
        self.repr = MapRepr::Linear(entries);
    }

    /// Iterate mutably over `(&K, &mut V)` pairs in insertion order.
    #[inline]
    pub fn iter_mut(&mut self) -> impl ExactSizeIterator<Item = (&K, &mut V)> {
        if matches!(self.repr, MapRepr::KeyedValues(_)) {
            let MapRepr::KeyedValues(kv) = &mut self.repr else {
                unreachable!()
            };
            let len = kv.values.len();
            return IterMut {
                inner: IterMutInner::KeyedValues {
                    keys: kv.keys[..len].iter(),
                    values: kv.values.iter_mut(),
                },
            };
        }
        IterMut {
            inner: IterMutInner::Slice(self.as_mut_slice().iter_mut()),
        }
    }

    /// Return the underlying mutable slice of `(K, V)` pairs in insertion order.
    ///
    /// Callers must not mutate keys in a way that invalidates the hash index.
    #[inline]
    pub(crate) fn as_mut_slice(&mut self) -> &mut [(K, V)] {
        let needs_materialize = match &self.repr {
            MapRepr::Linear(_) | MapRepr::Hashed(_) => false,
            MapRepr::SharedSlice { data, .. } => {
                Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0
            }
            MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => true,
        };
        if needs_materialize {
            self.materialize_shared();
        }
        match &mut self.repr {
            MapRepr::Linear(v) => v.as_mut_slice(),
            MapRepr::Hashed(h) => h.entries.as_mut_slice(),
            MapRepr::SharedSlice { data, start, end } => {
                let s = *start as usize;
                let e = *end as usize;
                let slice =
                    Arc::get_mut(data).expect("unique Arc (strong == 1, weak == 0) checked above");
                &mut slice[s..e]
            }
            MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => unreachable!(),
        }
    }

    /// Replace the value at a known entry index without altering keys or index state.
    #[inline]
    pub(crate) fn set_value_at(&mut self, idx: usize, value: V) {
        if let MapRepr::KeyedValues(kv) = &mut self.repr {
            kv.values[idx] = value;
            return;
        }
        self.as_mut_slice()[idx].1 = value;
    }

    /// Consume the map into a `Vec<(K, V)>` with at least `min_cap` capacity,
    /// moving entries out without cloning when backed by a uniquely-owned
    /// `SharedSlice` (`Arc::strong_count == 1`).
    #[inline]
    pub(crate) fn into_entries_moving(
        self,
        min_cap: usize,
        mut empty_val: impl FnMut() -> V,
    ) -> Vec<(K, V)>
    where
        K: Default,
    {
        match self.repr {
            MapRepr::Linear(mut v) => {
                if v.capacity() < min_cap {
                    v.reserve(min_cap - v.len());
                }
                v
            }
            MapRepr::Hashed(h) => {
                let mut v = h.entries;
                if v.capacity() < min_cap {
                    v.reserve(min_cap - v.len());
                }
                v
            }
            MapRepr::SharedSlice {
                mut data,
                start,
                end,
            } => {
                let s = start as usize;
                let e = end as usize;
                let len = e - s;
                let mut out = Vec::with_capacity(len.max(min_cap));
                if let Some(slice) = Arc::get_mut(&mut data) {
                    for entry in &mut slice[s..e] {
                        let k = std::mem::take(&mut entry.0);
                        let v = std::mem::replace(&mut entry.1, empty_val());
                        out.push((k, v));
                    }
                } else {
                    out.extend_from_slice(&data[s..e]);
                }
                out
            }
            MapRepr::Projected { data, indices, len } => {
                let n = usize::from(len);
                let mut out = Vec::with_capacity(n.max(min_cap));
                for &i in &indices[..n] {
                    out.push(data[usize::from(i)].clone());
                }
                out
            }
            MapRepr::KeyedValues(kv) => {
                let KeyedValuesMap { keys, values } = *kv;
                let mut out = Vec::with_capacity(values.len().max(min_cap));
                for (k, v) in keys.iter().zip(values) {
                    out.push((k.clone(), v));
                }
                out
            }
        }
    }

    /// Consume the map and return its underlying insertion-ordered entry vector.
    #[inline]
    pub(crate) fn into_entries(self) -> Vec<(K, V)> {
        match self.repr {
            MapRepr::Linear(v) => v,
            MapRepr::Hashed(h) => h.entries,
            MapRepr::SharedSlice { data, start, end } => {
                data[start as usize..end as usize].to_vec()
            }
            MapRepr::Projected { data, indices, len } => indices[..usize::from(len)]
                .iter()
                .map(|&i| data[usize::from(i)].clone())
                .collect(),
            MapRepr::KeyedValues(kv) => {
                let KeyedValuesMap { keys, values } = *kv;
                keys.iter().cloned().zip(values).collect()
            }
        }
    }

    /// Access uniquely-owned `SharedSlice` backing storage (`Arc::strong_count == 1`).
    #[inline]
    #[allow(clippy::type_complexity)]
    pub(crate) fn try_unique_shared_mut(&mut self) -> Option<(&mut [(K, V)], u32, &mut u32)> {
        if let MapRepr::SharedSlice { data, start, end } = &mut self.repr {
            let slice = Arc::get_mut(data)?;
            Some((slice, *start, end))
        } else {
            None
        }
    }
}

impl<K: Eq + Hash, V> OrderedMap<K, V> {
    /// Construct an `OrderedMap` from a fresh `Arc<[(K, V)]>` of length
    /// `<= INDEX_THRESHOLD`, keeping it as a single-allocation `SharedSlice`
    /// when all keys are distinct and deduplicating with last-value-wins if any
    /// duplicate key is present.
    #[inline]
    pub(crate) fn from_shared_entries_dedup(data: Arc<[(K, V)]>) -> Self
    where
        K: Clone,
        V: Clone,
    {
        let len = data.len();
        debug_assert!(len <= INDEX_THRESHOLD);
        if len == 0 {
            return Self::new();
        }
        let mut has_dup = false;
        'outer: for i in 1..len {
            let key = &data[i].0;
            for j in 0..i {
                if data[j].0 == *key {
                    has_dup = true;
                    break 'outer;
                }
            }
        }
        if !has_dup {
            #[allow(clippy::cast_possible_truncation)]
            return Self {
                repr: MapRepr::SharedSlice {
                    data,
                    start: 0,
                    end: len as u32,
                },
            };
        }
        Self::dedup_shared_slow(&data)
    }

    #[cold]
    #[inline(never)]
    fn dedup_shared_slow(data: &[(K, V)]) -> Self
    where
        K: Clone,
        V: Clone,
    {
        let mut map = Self::with_capacity(data.len());
        for (k, v) in data {
            map.insert(k.clone(), v.clone());
        }
        map
    }

    /// Construct a `SharedSlice` from an `Arc<[(K, V)]>` whose keys are already
    /// known to be unique and `len <= INDEX_THRESHOLD`.
    #[inline]
    pub(crate) fn from_shared_unique(data: Arc<[(K, V)]>) -> Self {
        let len = data.len();
        debug_assert!(len <= INDEX_THRESHOLD);
        if len == 0 {
            return Self::new();
        }
        #[allow(clippy::cast_possible_truncation)]
        Self {
            repr: MapRepr::SharedSlice {
                data,
                start: 0,
                end: len as u32,
            },
        }
    }

    /// Construct an `OrderedMap` backed by a shared key slice `keys` and a
    /// parallel `values` vector (`keys.len() == values.len()`).
    ///
    /// Keys must be distinct. Maps of length `<= INDEX_THRESHOLD` share `keys`
    /// via [`MapRepr::KeyedValues`] without duplicating key allocations; larger
    /// maps promote to [`MapRepr::Hashed`].
    #[inline]
    pub(crate) fn from_shared_keys(keys: Arc<[K]>, values: Vec<V>) -> Self
    where
        K: Clone,
    {
        assert_eq!(
            keys.len(),
            values.len(),
            "OrderedMap::from_shared_keys requires keys.len() == values.len()"
        );
        if values.is_empty() {
            return Self::new();
        }
        #[cfg(debug_assertions)]
        for i in 1..keys.len() {
            for j in 0..i {
                debug_assert!(keys[i] != keys[j], "duplicate key in from_shared_keys");
            }
        }
        if values.len() > INDEX_THRESHOLD {
            let entries: Vec<(K, V)> = keys.iter().cloned().zip(values).collect();
            return Self::from_unique_entries(entries);
        }
        Self {
            repr: MapRepr::KeyedValues(Box::new(KeyedValuesMap { keys, values })),
        }
    }

    /// Mutate the underlying entry vector directly in place, restoring the
    /// `Linear`/`Hashed` lookup index invariant afterwards.
    ///
    /// Callers must ensure keys in the resulting vector remain unique.
    #[inline]
    pub(crate) fn mutate_entries_unique<R>(&mut self, f: impl FnOnce(&mut Vec<(K, V)>) -> R) -> R
    where
        K: Clone,
        V: Clone,
    {
        if matches!(
            self.repr,
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_)
        ) {
            self.materialize_shared();
        }
        match &mut self.repr {
            MapRepr::Linear(entries) => {
                let res = f(entries);
                if entries.len() > INDEX_THRESHOLD {
                    let owned = std::mem::take(entries);
                    self.repr = MapRepr::Hashed(Box::new(HashedMap::from_entries(owned)));
                }
                res
            }
            MapRepr::Hashed(h) => {
                let res = f(&mut h.entries);
                if h.entries.len() <= INDEX_THRESHOLD {
                    let owned = std::mem::take(&mut h.entries);
                    self.repr = MapRepr::Linear(owned);
                } else {
                    h.rebuild_index();
                }
                res
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                unreachable!()
            }
        }
    }

    /// Truncate the map to its first `new_len` entries while preserving the
    /// representation invariant.
    #[inline]
    pub(crate) fn truncate(&mut self, new_len: usize) {
        match &mut self.repr {
            MapRepr::Linear(v) => {
                if new_len < v.len() {
                    v.truncate(new_len);
                }
            }
            MapRepr::Hashed(h) => {
                if new_len >= h.entries.len() {
                    return;
                }
                h.entries.truncate(new_len);
                if h.entries.len() <= INDEX_THRESHOLD {
                    let owned = std::mem::take(&mut h.entries);
                    self.repr = MapRepr::Linear(owned);
                } else {
                    h.rebuild_index();
                }
            }
            MapRepr::SharedSlice { start, end, .. } => {
                let cur = (*end - *start) as usize;
                if new_len < cur {
                    #[allow(clippy::cast_possible_truncation)]
                    {
                        *end = *start + new_len as u32;
                    }
                }
            }
            MapRepr::Projected { len, .. } => {
                if new_len < usize::from(*len) {
                    #[allow(clippy::cast_possible_truncation)]
                    {
                        *len = new_len as u8;
                    }
                }
            }
            MapRepr::KeyedValues(kv) => {
                if new_len < kv.values.len() {
                    kv.values.truncate(new_len);
                }
            }
        }
    }

    #[inline]
    fn find_index<Q>(&self, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match &self.repr {
            MapRepr::Linear(v) => v.iter().position(|(k, _)| k.borrow() == key),
            MapRepr::Hashed(h) => h.find_index(key),
            MapRepr::SharedSlice { data, start, end } => data[*start as usize..*end as usize]
                .iter()
                .position(|(k, _)| k.borrow() == key),
            MapRepr::Projected { data, indices, len } => indices[..usize::from(*len)]
                .iter()
                .position(|&i| data[usize::from(i)].0.borrow() == key),
            MapRepr::KeyedValues(kv) => kv.keys[..kv.values.len()]
                .iter()
                .position(|k| k.borrow() == key),
        }
    }

    /// Insert a key-value pair into an owned map (`Linear` or `Hashed`) without
    /// requiring `K: Clone, V: Clone`. Panics if called on a shared/projected map.
    #[allow(clippy::cast_possible_truncation)]
    fn insert_owned_inner(&mut self, key: K, value: V) -> Option<V> {
        match &mut self.repr {
            MapRepr::Linear(entries) => {
                if let Some(pos) = entries.iter().position(|(k, _)| *k == key) {
                    return Some(std::mem::replace(&mut entries[pos].1, value));
                }
                entries.push((key, value));
                if entries.len() > INDEX_THRESHOLD {
                    let owned = std::mem::take(entries);
                    self.repr = MapRepr::Hashed(Box::new(HashedMap::from_entries(owned)));
                }
                None
            }
            MapRepr::Hashed(h) => {
                let hash = hash_key(&key, h.seed, h.secret);
                let mut slot = (hash as usize) & h.index.mask;
                loop {
                    let (slot_h, idx) = h.index.slots[slot];
                    if idx == EMPTY_SLOT {
                        let pos = h.entries.len();
                        h.entries.push((key, value));
                        if h.index.needs_grow(h.entries.len()) {
                            h.rebuild_index();
                        } else {
                            h.index.slots[slot] = (hash, pos);
                        }
                        return None;
                    }
                    if slot_h == hash && h.entries[idx].0 == key {
                        return Some(std::mem::replace(&mut h.entries[idx].1, value));
                    }
                    slot = (slot + 1) & h.index.mask;
                }
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                unreachable!("insert_owned_inner called on shared OrderedMap")
            }
        }
    }

    /// Insert a key-value pair. If the key already exists, its value is replaced
    /// in place (preserving its original insertion position) and the old value is
    /// returned.
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Clone,
        V: Clone,
    {
        if matches!(
            self.repr,
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_)
        ) {
            if let MapRepr::KeyedValues(kv) = &mut self.repr
                && let Some(pos) = kv.keys[..kv.values.len()].iter().position(|k| *k == key)
            {
                return Some(std::mem::replace(&mut kv.values[pos], value));
            }
            if let MapRepr::SharedSlice { data, start, end } = &mut self.repr
                && Arc::strong_count(data) == 1
                && let Some(slice) = Arc::get_mut(data)
            {
                let active = &mut slice[*start as usize..*end as usize];
                if let Some(pos) = active.iter().position(|(k, _)| *k == key) {
                    return Some(std::mem::replace(&mut active[pos].1, value));
                }
            }
            self.materialize_shared();
        }
        self.insert_owned_inner(key, value)
    }

    /// Append a key-value pair when the caller already knows `key` is not
    /// present in the map (for owned `Linear`/`Hashed` maps).
    pub(crate) fn push_unique(&mut self, key: K, value: V) {
        match &mut self.repr {
            MapRepr::Linear(entries) => {
                entries.push((key, value));
                if entries.len() > INDEX_THRESHOLD {
                    let owned = std::mem::take(entries);
                    self.repr = MapRepr::Hashed(Box::new(HashedMap::from_entries(owned)));
                }
            }
            MapRepr::Hashed(h) => {
                let pos = h.entries.len();
                let hash = hash_key(&key, h.seed, h.secret);
                h.entries.push((key, value));
                if h.index.needs_grow(h.entries.len()) {
                    h.rebuild_index();
                } else {
                    h.index.insert_slot(hash, pos);
                }
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                unreachable!("push_unique called on shared OrderedMap")
            }
        }
    }

    /// Construct an `OrderedMap` from a `Vec` whose keys are already known to
    /// be unique, building the hash index once if `entries.len() > INDEX_THRESHOLD`.
    #[inline]
    pub(crate) fn from_unique_entries(entries: Vec<(K, V)>) -> Self {
        if entries.len() > INDEX_THRESHOLD {
            Self {
                repr: MapRepr::Hashed(Box::new(HashedMap::from_entries(entries))),
            }
        } else {
            Self {
                repr: MapRepr::Linear(entries),
            }
        }
    }

    /// Look up a value by key.
    #[inline]
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        match &self.repr {
            MapRepr::Linear(v) => v.iter().find(|(k, _)| k.borrow() == key).map(|(_, v)| v),
            MapRepr::Hashed(h) => h.find_index(key).map(|i| &h.entries[i].1),
            MapRepr::SharedSlice { data, start, end } => data[*start as usize..*end as usize]
                .iter()
                .find(|(k, _)| k.borrow() == key)
                .map(|(_, v)| v),
            MapRepr::Projected { data, indices, len } => {
                for &i in &indices[..usize::from(*len)] {
                    let (k, v) = &data[usize::from(i)];
                    if k.borrow() == key {
                        return Some(v);
                    }
                }
                None
            }
            MapRepr::KeyedValues(kv) => kv.keys[..kv.values.len()]
                .iter()
                .position(|k| k.borrow() == key)
                .map(|i| &kv.values[i]),
        }
    }

    /// Look up an entry's insertion index and value reference by key.
    #[inline]
    pub(crate) fn get_full<Q>(&self, key: &Q) -> Option<(usize, &V)>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let idx = self.find_index(key)?;
        self.get_index(idx).map(|(_, v)| (idx, v))
    }

    /// Take `(key, value)` out of an owned map that is being consumed and
    /// immediately dropped (never looked up for the same key twice).
    ///
    /// Checks `hint_idx` first so fields matching insertion order resolve in O(1)
    /// without scanning or hashing. Leaves `(K::default(), replacement)` in the
    /// slot; callers must only query non-empty keys and must drop the map once
    /// draining finishes.
    #[inline]
    pub(crate) fn take_entry_draining(
        &mut self,
        key: &str,
        hint_idx: usize,
        replacement: V,
    ) -> Option<(K, V)>
    where
        K: Borrow<str> + Default + Clone,
        V: Clone,
    {
        let pos = if let Some((k, _)) = self.get_index(hint_idx)
            && k.borrow() == key
        {
            hint_idx
        } else {
            self.find_index(key)?
        };
        let slice = self.as_mut_slice();
        let owned_key = std::mem::take(&mut slice[pos].0);
        let owned_val = std::mem::replace(&mut slice[pos].1, replacement);
        Some((owned_key, owned_val))
    }

    /// Look up a mutable reference to a value by key.
    #[inline]
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
        Q: Hash + Eq + ?Sized,
    {
        let pos = self.find_index(key)?;
        if matches!(self.repr, MapRepr::KeyedValues(_)) {
            let MapRepr::KeyedValues(kv) = &mut self.repr else {
                unreachable!()
            };
            return Some(&mut kv.values[pos]);
        }
        Some(&mut self.as_mut_slice()[pos].1)
    }

    /// Return `true` if the map contains `key`.
    #[inline]
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.find_index(key).is_some()
    }

    /// Move the value for `key` out of an owned (`Linear` / `Hashed` /
    /// `KeyedValues`) map, leaving `placeholder` in its slot, without
    /// materializing or cloning any other entry.
    ///
    /// Returns `Err(placeholder)` when the key is absent or the map is a
    /// shared view (`SharedSlice` / `Projected`), so the caller can fall back
    /// to a borrowed lookup.
    #[inline]
    pub(crate) fn take_owned<Q>(&mut self, key: &Q, placeholder: V) -> Result<V, V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let MapRepr::KeyedValues(kv) = &mut self.repr {
            let Some(pos) = kv.keys[..kv.values.len()]
                .iter()
                .position(|k| k.borrow() == key)
            else {
                return Err(placeholder);
            };
            return Ok(std::mem::replace(&mut kv.values[pos], placeholder));
        }
        if !matches!(self.repr, MapRepr::Linear(_) | MapRepr::Hashed(_)) {
            return Err(placeholder);
        }
        let Some(pos) = self.find_index(key) else {
            return Err(placeholder);
        };
        Ok(std::mem::replace(
            &mut self.as_mut_slice_owned()[pos].1,
            placeholder,
        ))
    }

    /// Remove a key-value pair preserving the order of remaining entries.
    pub fn shift_remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
        Q: Hash + Eq + ?Sized,
    {
        let pos = self.find_index(key)?;
        if matches!(
            self.repr,
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_)
        ) {
            self.materialize_shared();
        }
        match &mut self.repr {
            MapRepr::Linear(v) => Some(v.remove(pos).1),
            MapRepr::Hashed(h) => {
                let (_, val) = h.entries.remove(pos);
                if h.entries.len() <= INDEX_THRESHOLD {
                    let owned = std::mem::take(&mut h.entries);
                    self.repr = MapRepr::Linear(owned);
                } else {
                    h.rebuild_index();
                }
                Some(val)
            }
            MapRepr::SharedSlice { .. } | MapRepr::Projected { .. } | MapRepr::KeyedValues(_) => {
                unreachable!()
            }
        }
    }
}

impl<V> OrderedMap<String, V> {
    /// Look up a value by `&str` key using inline short-string equality
    /// (`fast_str_eq`), avoiding `libc::memcmp` PLT calls on GraphQL identifiers.
    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn get_str(&self, key: &str) -> Option<&V> {
        match &self.repr {
            MapRepr::Linear(v) => {
                for (k, val) in v {
                    if fast_str_eq(k, key) {
                        return Some(val);
                    }
                }
                None
            }
            MapRepr::Hashed(h) => {
                let hash = hash_key(key, h.seed, h.secret);
                let mut pos = (hash as usize) & h.index.mask;
                loop {
                    let (slot_h, idx) = h.index.slots[pos];
                    if idx == EMPTY_SLOT {
                        return None;
                    }
                    if slot_h == hash && fast_str_eq(&h.entries[idx].0, key) {
                        return Some(&h.entries[idx].1);
                    }
                    pos = (pos + 1) & h.index.mask;
                }
            }
            MapRepr::SharedSlice { data, start, end } => {
                for (k, val) in &data[*start as usize..*end as usize] {
                    if fast_str_eq(k, key) {
                        return Some(val);
                    }
                }
                None
            }
            MapRepr::Projected { data, indices, len } => {
                for &i in &indices[..usize::from(*len)] {
                    let (k, val) = &data[usize::from(i)];
                    if fast_str_eq(k, key) {
                        return Some(val);
                    }
                }
                None
            }
            MapRepr::KeyedValues(kv) => {
                for (i, k) in kv.keys[..kv.values.len()].iter().enumerate() {
                    if fast_str_eq(k, key) {
                        return Some(&kv.values[i]);
                    }
                }
                None
            }
        }
    }

    /// Return `true` if the map contains `&str` `key` using `fast_str_eq`.
    #[inline]
    pub(crate) fn contains_str(&self, key: &str) -> bool {
        self.get_str(key).is_some()
    }
}

impl<K: Clone, V: Clone> IntoIterator for OrderedMap<K, V> {
    type Item = (K, V);
    type IntoIter = std::vec::IntoIter<(K, V)>;

    fn into_iter(self) -> Self::IntoIter {
        self.into_entries().into_iter()
    }
}

impl<'a, K, V> IntoIterator for &'a OrderedMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<K: Eq + Hash, V> FromIterator<(K, V)> for OrderedMap<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut map = Self::with_capacity(lower);
        for (k, v) in iter {
            map.insert_owned_inner(k, v);
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_owned_moves_value_out_of_linear_and_hashed_maps() {
        let mut linear: OrderedMap<String, Vec<u8>> = OrderedMap::new();
        linear.insert("a".to_owned(), vec![1]);
        linear.insert("b".to_owned(), vec![2]);
        assert!(matches!(linear.repr, MapRepr::Linear(_)));
        assert_eq!(linear.take_owned("b", Vec::new()), Ok(vec![2]));
        assert_eq!(linear.get("b"), Some(&Vec::new()));
        assert_eq!(linear.get("a"), Some(&vec![1]));
        assert_eq!(linear.take_owned("missing", vec![9]), Err(vec![9]));

        let mut hashed: OrderedMap<String, Vec<u8>> = OrderedMap::new();
        for i in 0..=INDEX_THRESHOLD {
            hashed.insert(format!("k{i}"), vec![u8::try_from(i).unwrap()]);
        }
        assert!(matches!(hashed.repr, MapRepr::Hashed(_)));
        assert_eq!(hashed.take_owned("k3", Vec::new()), Ok(vec![3]));
        assert_eq!(hashed.get("k3"), Some(&Vec::new()));
        assert_eq!(hashed.len(), INDEX_THRESHOLD + 1);
        assert_mode_invariant(&hashed);
    }

    #[test]
    fn take_owned_declines_shared_views_without_materializing() {
        let data: Arc<[(String, i32)]> = Arc::from([("a".to_owned(), 1), ("b".to_owned(), 2)]);
        let mut shared = OrderedMap::from_shared_slice(Arc::clone(&data), 0, 2);
        assert_eq!(shared.take_owned("a", 0), Err(0));
        assert!(matches!(shared.repr, MapRepr::SharedSlice { .. }));
        assert_eq!(shared.get("a"), Some(&1));

        let mut indices = [0u8; PROJECTED_INLINE_CAP];
        indices[0] = 1;
        let mut projected = OrderedMap::from_projected(data, indices, 1);
        assert_eq!(projected.take_owned("b", 0), Err(0));
        assert!(matches!(projected.repr, MapRepr::Projected { .. }));
        assert_eq!(projected.get("b"), Some(&2));
    }

    fn assert_mode_invariant<K: Eq + Hash, V>(map: &OrderedMap<K, V>) {
        match &map.repr {
            MapRepr::Linear(entries) => assert!(
                entries.len() <= INDEX_THRESHOLD,
                "Linear mode must only hold <= {INDEX_THRESHOLD} entries, got {}",
                entries.len()
            ),
            MapRepr::Hashed(h) => {
                assert!(
                    h.entries.len() > INDEX_THRESHOLD,
                    "Hashed mode must only hold > {INDEX_THRESHOLD} entries, got {}",
                    h.entries.len()
                );
                let occupied: Vec<(u64, usize)> = h
                    .index
                    .slots
                    .iter()
                    .copied()
                    .filter(|&(_, idx)| idx != EMPTY_SLOT)
                    .collect();
                assert_eq!(occupied.len(), h.entries.len());
                for (i, (k, _)) in h.entries.iter().enumerate() {
                    let hash = hash_key(k, h.seed, h.secret);
                    assert!(
                        occupied.contains(&(hash, i)),
                        "entry index {i} missing from hash table"
                    );
                }
            }
            MapRepr::SharedSlice { data, start, end } => {
                assert!(*start <= *end && (*end as usize) <= data.len());
                assert!((*end - *start) as usize <= INDEX_THRESHOLD);
            }
            MapRepr::Projected { data, indices, len } => {
                assert!(usize::from(*len) <= PROJECTED_INLINE_CAP);
                for &idx in &indices[..usize::from(*len)] {
                    assert!(usize::from(idx) < data.len());
                }
            }
            MapRepr::KeyedValues(kv) => {
                assert!(kv.values.len() <= kv.keys.len());
                assert!(kv.keys.len() <= INDEX_THRESHOLD);
            }
        }
    }

    const _: () = assert!(
        std::mem::size_of::<OrderedMap<String, crate::Value>>() == 32,
        "OrderedMap<String, Value> must remain 32 bytes"
    );

    #[test]
    fn ordered_map_preserves_mode_invariant_across_insert_remove_and_clear() {
        let mut map = OrderedMap::new();
        assert_mode_invariant(&map);

        // Grow past INDEX_THRESHOLD: Linear -> Hashed.
        for i in 0..(INDEX_THRESHOLD + 6) {
            assert_eq!(map.insert(format!("k{i}"), i), None);
            assert_mode_invariant(&map);
        }
        assert!(matches!(map.repr, MapRepr::Hashed(_)));

        // Overwrite in Hashed mode preserves order and mode.
        assert_eq!(map.insert("k0".to_owned(), 999), Some(0));
        assert_mode_invariant(&map);
        assert_eq!(map.get("k0"), Some(&999));

        // Shrink back to INDEX_THRESHOLD: Hashed -> Linear.
        for i in 0..6 {
            assert!(map.shift_remove(&format!("k{i}")).is_some());
            assert_mode_invariant(&map);
        }
        assert!(matches!(map.repr, MapRepr::Linear(_)));

        // Grow again, then clear(): must return to Linear mode.
        for i in 0..10 {
            map.insert(format!("extra{i}"), i);
            assert_mode_invariant(&map);
        }
        assert!(matches!(map.repr, MapRepr::Hashed(_)));
        map.clear();
        assert!(matches!(map.repr, MapRepr::Linear(_)));
        assert_mode_invariant(&map);

        // Re-insert one element after clear(): stays Linear and readable.
        map.insert("after_clear".to_owned(), 42);
        assert!(matches!(map.repr, MapRepr::Linear(_)));
        assert_mode_invariant(&map);
        assert_eq!(map.get("after_clear"), Some(&42));
    }

    #[test]
    fn ordered_map_handles_hash_collisions_in_hashed_mode() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct Collide(usize);
        impl Hash for Collide {
            fn hash<H: Hasher>(&self, state: &mut H) {
                0u64.hash(state);
            }
        }

        let mut map = OrderedMap::new();
        for i in 0..(INDEX_THRESHOLD + 5) {
            map.insert(Collide(i), i * 10);
            assert_mode_invariant(&map);
        }
        for i in 0..(INDEX_THRESHOLD + 5) {
            assert_eq!(map.get(&Collide(i)), Some(&(i * 10)));
        }
        assert_eq!(map.shift_remove(&Collide(3)), Some(30));
        assert_mode_invariant(&map);
        assert_eq!(map.get(&Collide(3)), None);
        assert_eq!(
            map.get(&Collide(INDEX_THRESHOLD + 4)),
            Some(&((INDEX_THRESHOLD + 4) * 10))
        );
    }

    #[test]
    fn ordered_map_shared_slice_and_projection_behave_identically() {
        let data: Arc<[(String, i32)]> = Arc::from([
            ("a".to_owned(), 1),
            ("b".to_owned(), 2),
            ("c".to_owned(), 3),
            ("d".to_owned(), 4),
        ]);
        let shared = OrderedMap::from_shared_slice(Arc::clone(&data), 0, 3);
        let projected = OrderedMap::from_projected(Arc::clone(&data), [0, 2, 3, 0, 0, 0, 0], 3);

        assert_eq!(shared.len(), 3);
        assert_eq!(shared.get("b"), Some(&2));
        assert_eq!(shared.get("d"), None);
        assert_eq!(
            shared
                .iter()
                .map(|(k, &v)| (k.as_str(), v))
                .collect::<Vec<_>>(),
            vec![("a", 1), ("b", 2), ("c", 3)]
        );

        assert_eq!(projected.len(), 3);
        assert_eq!(projected.get("a"), Some(&1));
        assert_eq!(projected.get("b"), None);
        assert_eq!(projected.get("d"), Some(&4));
        assert_eq!(projected.get_index(1), Some((&"c".to_owned(), &3)));
        assert_eq!(
            projected
                .iter()
                .map(|(k, &v)| (k.as_str(), v))
                .collect::<Vec<_>>(),
            vec![("a", 1), ("c", 3), ("d", 4)]
        );

        // Mutating a clone of a projected map materializes without affecting the original.
        let mut mutated = projected.clone();
        assert_eq!(mutated.insert("c".to_owned(), 30), Some(3));
        assert_eq!(mutated.get("c"), Some(&30));
        assert_eq!(projected.get("c"), Some(&3));
        assert_eq!(mutated.shift_remove("a"), Some(1));
        assert_eq!(mutated.len(), 2);
        assert_eq!(projected.len(), 3);
    }

    #[test]
    fn as_mut_slice_materializes_without_panicking_when_weak_ref_exists() {
        let data: Arc<[(String, i32)]> = Arc::from([("a".to_owned(), 1), ("b".to_owned(), 2)]);
        let weak = Arc::downgrade(&data);
        let mut map = OrderedMap::from_shared_slice(data, 0, 2);
        assert!(weak.upgrade().is_some());

        let slice = map.as_mut_slice();
        assert_eq!(slice.len(), 2);
        slice[0].1 = 99;

        assert_eq!(map.get("a"), Some(&99));
        assert_eq!(map.get("b"), Some(&2));
        assert!(matches!(map.repr, MapRepr::Linear(_)));
        assert!(weak.upgrade().is_none());
    }

    /// Return `(total_probes, max_probe)` across all entries in `Hashed` mode,
    /// where a direct hit on the first slot counts as 1 probe.
    fn hash_probe_stats<K: Eq + Hash, V>(map: &OrderedMap<K, V>) -> Option<(usize, usize)> {
        let MapRepr::Hashed(h) = &map.repr else {
            return None;
        };
        let mut total = 0usize;
        let mut max_probe = 0usize;
        for (expected_idx, (k, _)) in h.entries.iter().enumerate() {
            let hash = hash_key(k, h.seed, h.secret);
            #[allow(clippy::cast_possible_truncation)]
            let mut pos = (hash as usize) & h.index.mask;
            let mut probes = 0usize;
            loop {
                probes += 1;
                let (slot_h, idx) = h.index.slots[pos];
                assert_ne!(idx, EMPTY_SLOT, "entry missing from hash index");
                if slot_h == hash && idx == expected_idx {
                    break;
                }
                pos = (pos + 1) & h.index.mask;
            }
            total += probes;
            max_probe = max_probe.max(probes);
        }
        Some((total, max_probe))
    }

    /// Reproduce the pre-fix unseeded Fx-style hash function for `&str`.
    fn legacy_unseeded_fx_hash(s: &str) -> u64 {
        const LEGACY_FX_K: u64 = 0x517c_c1b7_2722_0a95;
        let mut h = 0u64;
        let mut bytes = s.as_bytes();
        while let Some((chunk, rest)) = bytes.split_first_chunk::<8>() {
            h = (h.rotate_left(5) ^ u64::from_ne_bytes(*chunk)).wrapping_mul(LEGACY_FX_K);
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
            h = (h.rotate_left(5) ^ u64::from(u32::from_ne_bytes(*chunk)))
                .wrapping_mul(LEGACY_FX_K);
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<2>() {
            h = (h.rotate_left(5) ^ u64::from(u16::from_ne_bytes(*chunk)))
                .wrapping_mul(LEGACY_FX_K);
            bytes = rest;
        }
        if let Some(&b) = bytes.first() {
            h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(LEGACY_FX_K);
        }
        // `str::hash` writes a trailing `0xff` discriminator.
        (h.rotate_left(5) ^ 0xff).wrapping_mul(LEGACY_FX_K)
    }

    /// Build `count` distinct 16-byte ASCII keys that all collide on all 64 bits
    /// of [`legacy_unseeded_fx_hash`].
    fn build_legacy_colliding_keys(count: usize) -> Vec<String> {
        const LEGACY_FX_K: u64 = 0x517c_c1b7_2722_0a95;
        const TARGET_XOR: u64 = 0x4142_4344_4546_4748;
        let mut keys = Vec::with_capacity(count);
        let mut n = 0u64;
        while keys.len() < count {
            // 8 ASCII hex digits in `w0` -> guaranteed printable ASCII, distinct per `n`.
            let mut b0 = [0u8; 8];
            let mut tmp = n;
            for byte in &mut b0 {
                let nibble = (tmp & 0xf) as u8;
                *byte = if nibble < 10 {
                    b'0' + nibble
                } else {
                    b'a' + (nibble - 10)
                };
                tmp >>= 4;
            }
            n += 1;
            let w0 = u64::from_ne_bytes(b0);
            let h1 = w0.wrapping_mul(LEGACY_FX_K);
            let w1 = h1.rotate_left(5) ^ TARGET_XOR;
            // Accept any 8-byte ASCII `w1` (all bytes < 0x80) so it is valid UTF-8.
            if (w1 & 0x8080_8080_8080_8080) != 0 {
                continue;
            }
            let b1 = w1.to_ne_bytes();
            let mut key = [0u8; 16];
            key[..8].copy_from_slice(&b0);
            key[8..].copy_from_slice(&b1);
            keys.push(String::from_utf8(key.to_vec()).expect("pure ASCII"));
        }
        keys
    }

    #[test]
    fn ordered_map_resists_legacy_unseeded_fx_hash_collisions() {
        use std::fmt::Write as _;

        const N: usize = 2_000;
        let keys = build_legacy_colliding_keys(N);
        let first_legacy = legacy_unseeded_fx_hash(&keys[0]);
        for k in &keys[1..] {
            assert_eq!(
                legacy_unseeded_fx_hash(k),
                first_legacy,
                "crafted keys must collide on all 64 bits of the legacy unseeded hasher"
            );
        }

        // Encode as a single JSON object and decode through `Value::from_json`.
        let mut json = String::with_capacity(N * 32);
        json.push('{');
        for (i, k) in keys.iter().enumerate() {
            if i > 0 {
                json.push(',');
            }
            json.push('"');
            for b in k.bytes() {
                match b {
                    b'"' => json.push_str("\\\""),
                    b'\\' => json.push_str("\\\\"),
                    0x00..=0x1f => {
                        let _ = write!(json, "\\u{b:04x}");
                    }
                    _ => json.push(char::from(b)),
                }
            }
            json.push_str("\":");
            let _ = write!(json, "{i}");
        }
        json.push('}');

        let decoded = crate::Value::from_json(&json).expect("valid crafted JSON");
        let map = decoded.as_object().expect("decoded JSON object");
        assert_eq!(map.len(), N);
        for (i, (k, v)) in map.iter().enumerate() {
            assert_eq!(k, &keys[i], "insertion order preserved at index {i}");
            assert_eq!(v, &crate::Value::Int(i64::try_from(i).unwrap()));
        }

        // Under the legacy unseeded hasher, total probes would be N*(N+1)/2 (~2,001,000)
        // and max_probe would be N (2,000). With per-process random seeding + folded
        // multiply, probe lengths remain near-constant.
        let (total_probes, max_probe) = hash_probe_stats(map).expect("map must be in Hashed mode");
        assert!(
            total_probes < N * 4,
            "excessive total probes for legacy-colliding keys: {total_probes} for {N} keys"
        );
        assert!(
            max_probe < 64,
            "excessive max probe length for legacy-colliding keys: {max_probe}"
        );
    }

    struct ModelRng(u64);
    impl ModelRng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % (n as u64)).unwrap()
        }
    }

    fn model_key(rng: &mut ModelRng) -> String {
        let i = rng.below(24);
        match rng.below(3) {
            0 => format!("k{i}"),
            1 => format!("key_number_{i:02}_xx"),
            _ => "abcdefghijklmnopq"[..i.min(17)].to_owned(),
        }
    }

    fn check_against_model(
        map: &OrderedMap<String, i64>,
        model: &[(String, i64)],
        variants: &mut [u64; 5],
    ) {
        use std::fmt::Write as _;

        match &map.repr {
            MapRepr::Linear(_) => variants[0] += 1,
            MapRepr::Hashed(_) => variants[1] += 1,
            MapRepr::SharedSlice { .. } => variants[2] += 1,
            MapRepr::Projected { .. } => variants[3] += 1,
            MapRepr::KeyedValues(_) => variants[4] += 1,
        }
        assert_mode_invariant(map);
        if let MapRepr::Hashed(h) = &map.repr {
            for (i, (k, _)) in h.entries.iter().enumerate() {
                assert_eq!(h.find_index(k), Some(i), "hash index stale");
            }
        }
        assert_eq!(map.len(), model.len());
        assert_eq!(map.is_empty(), model.is_empty());
        let got: Vec<(String, i64)> = map.iter().map(|(k, v)| (k.clone(), *v)).collect();
        assert_eq!(got.as_slice(), model);
        assert_eq!(map.iter().len(), model.len());
        let mut it = map.iter();
        if it.next().is_some() {
            assert_eq!(it.len(), model.len() - 1);
        }
        assert_eq!(
            map.keys().cloned().collect::<Vec<_>>(),
            model.iter().map(|e| e.0.clone()).collect::<Vec<_>>()
        );
        assert_eq!(
            map.values().copied().collect::<Vec<_>>(),
            model.iter().map(|e| e.1).collect::<Vec<_>>()
        );
        if let Some(s) = map.try_as_slice() {
            assert_eq!(s, model);
        }
        for i in 0..model.len() + 2 {
            assert_eq!(
                map.get_index(i).map(|(k, v)| (k.clone(), *v)),
                model.get(i).cloned()
            );
        }
        let dbg = format!("{map:?}");
        let mut want = String::from("{");
        for (i, (k, v)) in model.iter().enumerate() {
            if i > 0 {
                want.push_str(", ");
            }
            let _ = write!(want, "{k:?}: {v:?}");
        }
        want.push('}');
        assert_eq!(dbg, want);
    }

    fn lookup_against_model(
        map: &OrderedMap<String, i64>,
        model: &[(String, i64)],
        rng: &mut ModelRng,
    ) {
        for _ in 0..6 {
            let k = model_key(rng);
            let want = model.iter().find(|e| e.0 == k).map(|e| e.1);
            assert_eq!(map.get(k.as_str()).copied(), want, "get {k}");
            assert_eq!(map.get_str(&k).copied(), want, "get_str {k}");
            assert_eq!(map.contains_key(k.as_str()), want.is_some());
            assert_eq!(map.contains_str(&k), want.is_some());
            let pos = model.iter().position(|e| e.0 == k);
            assert_eq!(
                map.get_full(k.as_str()).map(|(i, v)| (i, *v)),
                pos.map(|i| (i, model[i].1))
            );
        }
        for (k, v) in model {
            assert_eq!(map.get(k.as_str()), Some(v));
            assert_eq!(map.get_str(k), Some(v));
        }
    }

    type ModelPair = (OrderedMap<String, i64>, Vec<(String, i64)>);

    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn fresh_model_pair(rng: &mut ModelRng) -> ModelPair {
        let n = rng.below(20);
        let mut model: Vec<(String, i64)> = Vec::new();
        let mut raw: Vec<(String, i64)> = Vec::new();
        for _ in 0..n {
            let k = model_key(rng);
            let v = (rng.next() as i64) % 1000;
            raw.push((k.clone(), v));
            if let Some(e) = model.iter_mut().find(|e| e.0 == k) {
                e.1 = v;
            } else {
                model.push((k, v));
            }
        }
        match rng.below(7) {
            0 => (raw.into_iter().collect(), model),
            1 => (OrderedMap::from_unique_entries(model.clone()), model),
            2 if raw.len() <= INDEX_THRESHOLD => {
                (OrderedMap::from_shared_entries_dedup(Arc::from(raw)), model)
            }
            3 if model.len() <= INDEX_THRESHOLD => (
                OrderedMap::from_shared_unique(Arc::from(model.clone())),
                model,
            ),
            4 if !model.is_empty() => {
                let data: Arc<[(String, i64)]> = Arc::from(model.clone());
                let s = rng.below(model.len());
                let e = (s + rng.below(INDEX_THRESHOLD + 1)).min(model.len());
                let m = OrderedMap::from_shared_slice(data, s as u32, e as u32);
                (m, model[s..e].to_vec())
            }
            5 if !model.is_empty() => {
                let data: Arc<[(String, i64)]> = Arc::from(model.clone());
                let len = rng.below(PROJECTED_INLINE_CAP + 1).min(model.len());
                let mut idx: Vec<usize> = (0..model.len()).collect();
                for i in (1..idx.len()).rev() {
                    idx.swap(i, rng.below(i + 1));
                }
                let mut indices = [0u8; PROJECTED_INLINE_CAP];
                let mut sub = Vec::new();
                for i in 0..len {
                    indices[i] = idx[i] as u8;
                    sub.push(model[idx[i]].clone());
                }
                (OrderedMap::from_projected(data, indices, len as u8), sub)
            }
            6 if !model.is_empty() => {
                let keys: Arc<[String]> = model.iter().map(|(k, _)| k.clone()).collect();
                let values: Vec<i64> = model.iter().map(|(_, v)| *v).collect();
                (OrderedMap::from_shared_keys(keys, values), model)
            }
            _ => {
                let mut m = OrderedMap::new();
                for (k, v) in raw {
                    m.insert(k, v);
                }
                (m, model)
            }
        }
    }

    #[test]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::too_many_lines
    )]
    fn ordered_map_matches_vec_model() {
        let seeds: u64 = std::env::var("ARTEMIS_MAP_MODEL_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(60);
        let mut variants = [0u64; 5];
        for seed in 0..seeds {
            let mut rng =
                ModelRng(0x9E37_79B9_7F4A_7C15 ^ (seed.wrapping_mul(0x2545_F491_4F6C_DD1D)) | 1);
            let mut pool: Vec<ModelPair> = Vec::new();
            for _ in 0..3 {
                pool.push(fresh_model_pair(&mut rng));
            }
            for _step in 0..250 {
                if pool.is_empty() {
                    pool.push(fresh_model_pair(&mut rng));
                }
                let i = rng.below(pool.len());
                match rng.below(22) {
                    0 => {
                        if pool.len() < 8 {
                            pool.push(fresh_model_pair(&mut rng));
                        }
                    }
                    1 | 2 => {
                        if pool.len() < 8 {
                            let c = (pool[i].0.clone(), pool[i].1.clone());
                            pool.push(c);
                        } else {
                            let j = rng.below(pool.len());
                            pool.swap_remove(j);
                            continue;
                        }
                    }
                    3..=6 => {
                        let k = if rng.below(2) == 0 && !pool[i].1.is_empty() {
                            let j = rng.below(pool[i].1.len());
                            pool[i].1[j].0.clone()
                        } else {
                            model_key(&mut rng)
                        };
                        let v = (rng.next() as i64) % 1000;
                        let (m, model) = &mut pool[i];
                        let old = m.insert(k.clone(), v);
                        let want = if let Some(e) = model.iter_mut().find(|e| e.0 == k) {
                            Some(std::mem::replace(&mut e.1, v))
                        } else {
                            model.push((k, v));
                            None
                        };
                        assert_eq!(old, want);
                    }
                    7 | 8 => {
                        let k = if rng.below(3) > 0 && !pool[i].1.is_empty() {
                            let j = rng.below(pool[i].1.len());
                            pool[i].1[j].0.clone()
                        } else {
                            model_key(&mut rng)
                        };
                        let (m, model) = &mut pool[i];
                        let got = m.shift_remove(k.as_str());
                        let want = model
                            .iter()
                            .position(|e| e.0 == k)
                            .map(|p| model.remove(p).1);
                        assert_eq!(got, want);
                    }
                    9 => {
                        if pool[i].1.is_empty() {
                            continue;
                        }
                        let j = rng.below(pool[i].1.len());
                        let k = pool[i].1[j].0.clone();
                        let (m, model) = &mut pool[i];
                        *m.get_mut(k.as_str()).unwrap() += 7;
                        model[j].1 += 7;
                        assert!(m.get_mut("definitely-missing").is_none());
                    }
                    10 => {
                        let (m, model) = &mut pool[i];
                        assert_eq!(m.iter_mut().len(), model.len());
                        for (_, v) in m.iter_mut() {
                            *v += 1;
                        }
                        for e in model.iter_mut() {
                            e.1 += 1;
                        }
                    }
                    11 => {
                        if pool[i].1.is_empty() {
                            continue;
                        }
                        let j = rng.below(pool[i].1.len());
                        pool[i].0.set_value_at(j, -5);
                        pool[i].1[j].1 = -5;
                    }
                    12 => {
                        let n = rng.below(pool[i].1.len() + 2);
                        pool[i].0.truncate(n);
                        pool[i].1.truncate(n);
                    }
                    13 => {
                        if rng.below(4) != 0 {
                            continue;
                        }
                        pool[i].0.clear();
                        pool[i].1.clear();
                    }
                    14 => {
                        let (m, model) = pool.swap_remove(i);
                        let got: Vec<(String, i64)> = match rng.below(3) {
                            0 => m.into_entries(),
                            1 => m.into_iter().collect(),
                            _ => {
                                let cap = rng.below(20);
                                let v = m.into_entries_moving(cap, || 0);
                                assert!(v.capacity() >= cap);
                                v
                            }
                        };
                        assert_eq!(got, model);
                        continue;
                    }
                    15 => {
                        let k = format!("uniq{}", rng.below(1000));
                        let (m, model) = &mut pool[i];
                        if model.iter().any(|e| e.0 == k) {
                            continue;
                        }
                        let drop_first = rng.below(2) == 0 && !model.is_empty();
                        m.mutate_entries_unique(|raw| {
                            if drop_first {
                                raw.remove(0);
                            }
                            raw.push((k.clone(), 1));
                        });
                        if drop_first {
                            model.remove(0);
                        }
                        model.push((k, 1));
                    }
                    16 => {
                        let (m, model) = &mut pool[i];
                        if let Some((_, s, e)) = m.as_shared_slice() {
                            let ns = s + rng.below(e - s + 1);
                            let ne = ns + rng.below(e - ns + 1);
                            m.narrow_shared_slice(ns as u32, ne as u32);
                            *model = model[ns - s..ne - s].to_vec();
                        } else {
                            continue;
                        }
                    }
                    17 => {
                        let (m, model) = &mut pool[i];
                        if let Some((_, s, e)) = m.as_shared_slice() {
                            if e > 256 {
                                continue;
                            }
                            let len = rng.below(PROJECTED_INLINE_CAP + 1).min(e - s);
                            let mut idx: Vec<usize> = (s..e).collect();
                            for a in (1..idx.len()).rev() {
                                idx.swap(a, rng.below(a + 1));
                            }
                            let mut indices = [0u8; PROJECTED_INLINE_CAP];
                            let mut sub = Vec::new();
                            for a in 0..len {
                                indices[a] = idx[a] as u8;
                                sub.push(model[idx[a] - s].clone());
                            }
                            m.convert_shared_to_projected(indices, len as u8);
                            *model = sub;
                        } else {
                            continue;
                        }
                    }
                    18 => {
                        if pool[i].1.is_empty() {
                            continue;
                        }
                        let (mut m, model) = pool.swap_remove(i);
                        let mut order: Vec<usize> = (0..model.len()).collect();
                        for a in (1..order.len()).rev() {
                            order.swap(a, rng.below(a + 1));
                        }
                        for &j in &order {
                            let hint = if rng.below(2) == 0 {
                                j
                            } else {
                                rng.below(model.len() + 2)
                            };
                            if model[j].0.is_empty() {
                                continue;
                            }
                            let got = m.take_entry_draining(&model[j].0, hint, 0);
                            assert_eq!(got, Some(model[j].clone()), "drain {}", model[j].0);
                        }
                        continue;
                    }
                    19 => {
                        let (m, model) = &mut pool[i];
                        match m.leaf_access_mut() {
                            LeafMapAccess::Owned(v) => assert_eq!(v.as_slice(), model.as_slice()),
                            LeafMapAccess::UniqueShared { slice, start, end } => {
                                assert_eq!(&slice[start as usize..*end as usize], model.as_slice());
                            }
                            LeafMapAccess::ReadOnlyShared { data, start, end } => {
                                assert_eq!(&data[start..end], model.as_slice());
                            }
                            LeafMapAccess::Other => {}
                        }
                        if let Some((slice, start, end)) = m.try_unique_shared_mut() {
                            assert_eq!(&slice[start as usize..*end as usize], model.as_slice());
                        }
                    }
                    20 => {
                        let j = rng.below(pool.len());
                        assert_eq!(pool[i].0 == pool[j].0, pool[i].1 == pool[j].1);
                        let rebuilt: OrderedMap<String, i64> = pool[i].1.iter().cloned().collect();
                        assert_eq!(pool[i].0, rebuilt);
                        assert_eq!(rebuilt, pool[i].0);
                    }
                    _ => {
                        let (m, model) = &mut pool[i];
                        let s = m.as_mut_slice();
                        assert_eq!(s.len(), model.len());
                        if let Some(e) = s.first_mut() {
                            e.1 = 42;
                            model[0].1 = 42;
                        }
                    }
                }
                // Every map in the pool must still match its own model: a write
                // through one handle must never leak through another.
                for (m, model) in &pool {
                    check_against_model(m, model, &mut variants);
                }
                let j = rng.below(pool.len());
                lookup_against_model(&pool[j].0, &pool[j].1, &mut rng);
            }
        }
        assert!(
            variants.iter().all(|&v| v > 1000),
            "every OrderedMap variant must be exercised: {variants:?}"
        );
    }

    #[test]
    fn fast_str_eq_and_hashed_lookups_cover_all_lengths() {
        for len in 0..=40usize {
            let a: String = (0..len)
                .map(|i| char::from(b'a' + u8::try_from(i % 26).unwrap()))
                .collect();
            assert!(fast_str_eq(&a, &a.clone()));
            for pos in 0..len {
                let mut b = a.clone().into_bytes();
                b[pos] ^= 1;
                let b = String::from_utf8(b).unwrap();
                assert!(!fast_str_eq(&a, &b), "len {len} pos {pos}");
                assert!(!fast_str_eq(&b, &a));
            }
            let longer = format!("{a}x");
            assert!(!fast_str_eq(&a, &longer));
            assert!(!fast_str_eq(&longer, &a));
            if len > 0 {
                assert!(!fast_str_eq(&a, &a[..len - 1]));
            }
        }
        let mut m: OrderedMap<String, usize> = OrderedMap::new();
        let mut keys = Vec::new();
        for len in 0..=17usize {
            let base: String = (0..len)
                .map(|i| char::from(b'a' + u8::try_from(i % 26).unwrap()))
                .collect();
            keys.push(base.clone());
            if len > 0 {
                let mut b = base.clone().into_bytes();
                b[len - 1] = b'Z';
                keys.push(String::from_utf8(b).unwrap());
                let mut b = base.into_bytes();
                b[0] = b'Z';
                keys.push(String::from_utf8(b).unwrap());
            }
        }
        keys.sort();
        keys.dedup();
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(m.insert(k.clone(), i), None);
        }
        assert!(matches!(m.repr, MapRepr::Hashed(_)));
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(m.get(k.as_str()), Some(&i));
            assert_eq!(m.get_str(k), Some(&i));
        }
        assert_eq!(m.get_str("zzz"), None);
        assert_eq!(m.len(), keys.len());
    }

    /// Simulate `HashIndex`'s linear-probing insertion over `hashes` and return
    /// `(avg_probes, max_probe, full_64bit_duplicates)`.
    fn linear_probe_stats(hashes: &[u64]) -> (f64, usize, usize) {
        let n = hashes.len();
        let cap = ((n * 10) / 7 + 1).max(16).next_power_of_two();
        let mask = cap - 1;
        let mut occupied = vec![false; cap];
        let mut total_probes = 0usize;
        let mut max_probe = 0usize;
        for &h in hashes {
            #[allow(clippy::cast_possible_truncation)]
            let mut pos = (h as usize) & mask;
            let mut probes = 1usize;
            while occupied[pos] {
                pos = (pos + 1) & mask;
                probes += 1;
            }
            occupied[pos] = true;
            total_probes += probes;
            max_probe = max_probe.max(probes);
        }
        let mut sorted = hashes.to_vec();
        sorted.sort_unstable();
        let dups = sorted.windows(2).filter(|w| w[0] == w[1]).count();
        #[allow(clippy::cast_precision_loss)]
        let avg = total_probes as f64 / n.max(1) as f64;
        (avg, max_probe, dups)
    }

    #[test]
    fn hash_key_depends_on_seed_and_secret() {
        let keys: Vec<String> = (0..512).map(|i| format!("field_{i:04}")).collect();
        let (seed_a, secret_a) = (0x243f_6a88_85a3_08d3_u64, 0x1319_8a2e_0370_7345_u64);
        let (seed_b, secret_b) = (0xa409_3822_299f_31d0_u64, 0x082e_fa98_ec4e_6c89_u64);

        let hashes_base: Vec<u64> = keys
            .iter()
            .map(|k| hash_key(k.as_str(), seed_a, secret_a))
            .collect();
        let hashes_other_secret: Vec<u64> = keys
            .iter()
            .map(|k| hash_key(k.as_str(), seed_a, secret_b))
            .collect();
        let hashes_other_seed: Vec<u64> = keys
            .iter()
            .map(|k| hash_key(k.as_str(), seed_b, secret_a))
            .collect();

        let diff_secret = hashes_base
            .iter()
            .zip(&hashes_other_secret)
            .filter(|(a, b)| a != b)
            .count();
        let diff_seed = hashes_base
            .iter()
            .zip(&hashes_other_seed)
            .filter(|(a, b)| a != b)
            .count();
        assert_eq!(
            diff_secret,
            keys.len(),
            "different secrets must produce different hashes"
        );
        assert_eq!(
            diff_seed,
            keys.len(),
            "different seeds must produce different hashes"
        );

        let bucket_mask = 1024 - 1;
        let diff_buckets_secret = hashes_base
            .iter()
            .zip(&hashes_other_secret)
            .filter(|(a, b)| (*a & bucket_mask) != (*b & bucket_mask))
            .count();
        assert!(
            diff_buckets_secret > keys.len() * 9 / 10,
            "different secrets must redistribute low bucket bits: {diff_buckets_secret}/{}",
            keys.len()
        );

        let [_, proc_secret] = process_secret();
        assert_eq!(proc_secret & 1, 1, "process hash secret must be odd");
    }

    #[test]
    fn hash_key_structured_families_keep_near_ideal_probe_length() {
        const ALPHABET: &[u8; 64] =
            b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-";
        const N: usize = 1024;

        let sequential: Vec<String> = (0..N).map(|i| format!("item_{i}")).collect();
        let common_prefix: Vec<String> = (0..N)
            .map(|i| {
                format!(
                    "shared_graphql_field_prefix_{}{}",
                    char::from(ALPHABET[i % 64]),
                    char::from(ALPHABET[(i / 64) % 64]),
                )
            })
            .collect();
        let last_byte_only: Vec<String> = (0..64)
            .map(|i| format!("aaaaaaa{}", char::from(ALPHABET[i])))
            .collect();
        let high_bytes_of_word: Vec<String> = (0..N)
            .map(|i| {
                let mut b = *b"aaaaAAAA";
                b[5] = ALPHABET[i % 64];
                b[6] = ALPHABET[(i / 64) % 64];
                b[7] = ALPHABET[(i / 4096) % 64];
                String::from_utf8(b.to_vec()).unwrap()
            })
            .collect();
        let mut lengths_0_40 = vec![String::new()];
        for len in 1..=40usize {
            for ch in b'a'..=b'z' {
                lengths_0_40.push(std::iter::repeat_n(char::from(ch), len).collect());
            }
        }
        let xor_pairs_16b: Vec<String> = (0..N)
            .map(|i| {
                let mut b = *b"AAAAAAAAbbbbbbbb";
                let hi = u8::try_from(i % 32).unwrap();
                let lo = u8::try_from((i / 32) % 32).unwrap();
                // Pair changes in the high bytes of word 0 with matching XOR
                // deltas in word 1 (32 * 32 = 1024 distinct ASCII keys).
                b[6] ^= hi;
                b[7] ^= lo;
                b[8] ^= lo;
                b[14] ^= hi;
                b[15] ^= lo;
                String::from_utf8(b.to_vec()).unwrap()
            })
            .collect();

        let families: &[(&str, &[String])] = &[
            ("sequential_suffix", &sequential),
            ("common_prefix", &common_prefix),
            ("last_byte_only", &last_byte_only),
            ("high_bytes_of_word", &high_bytes_of_word),
            ("lengths_0_40", &lengths_0_40),
            ("xor_pairs_16b", &xor_pairs_16b),
        ];

        let secrets: &[(u64, u64)] = &[
            (0x243f_6a88_85a3_08d3, 0x1319_8a2e_0370_7345),
            (0xa409_3822_299f_31d0, 0x082e_fa98_ec4e_6c89),
            (0x4528_21e6_38d0_1377, 0xbe54_66cf_34e9_0c6d),
            (0xc0ac_29b7_c97c_50dd, 0x3f84_d5b5_b547_0917),
            (0x9216_d5d9_8979_fb1b, 0xd131_0ba6_98df_b5ad),
            (0x2ffd_72db_d01a_dfb7, 0xb8e1_afed_6a26_7e97),
        ];

        for &(seed, secret) in secrets {
            for &(name, keys) in families {
                let hashes: Vec<u64> = keys
                    .iter()
                    .map(|k| hash_key(k.as_str(), seed, secret))
                    .collect();
                let (avg_probes, max_probe, dups) = linear_probe_stats(&hashes);
                assert_eq!(
                    dups, 0,
                    "64-bit hash collision in {name} (seed={seed:#x}, secret={secret:#x})"
                );
                assert!(
                    avg_probes < 2.5,
                    "{name} avg probes/key too high ({avg_probes:.2}) for seed={seed:#x}, secret={secret:#x}"
                );
                assert!(
                    max_probe <= 32,
                    "{name} max probe too high ({max_probe}) for seed={seed:#x}, secret={secret:#x}"
                );
            }
        }
    }

    #[test]
    fn keyed_values_accessors_mutations_and_sharing() {
        let keys: Arc<[String]> =
            Arc::from(["id".to_owned(), "title".to_owned(), "score".to_owned()]);
        let mut a = OrderedMap::from_shared_keys(Arc::clone(&keys), vec![1, 2, 3]);
        let b = OrderedMap::from_shared_keys(Arc::clone(&keys), vec![10, 20, 30]);
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        assert_eq!(Arc::strong_count(&keys), 3);

        // Read accessors.
        assert_eq!(a.len(), 3);
        assert!(!a.is_empty());
        assert_eq!(a.get("id"), Some(&1));
        assert_eq!(a.get_str("title"), Some(&2));
        assert_eq!(a.get_str("missing"), None);
        assert_eq!(a.get_index(2), Some((&"score".to_owned(), &3)));
        assert_eq!(a.get_index(3), None);
        assert!(a.try_as_slice().is_none());
        assert_eq!(
            a.iter().map(|(k, &v)| (k.as_str(), v)).collect::<Vec<_>>(),
            vec![("id", 1), ("title", 2), ("score", 3)]
        );
        assert_eq!(format!("{a:?}"), r#"{"id": 1, "title": 2, "score": 3}"#);

        // PartialEq against Linear map.
        let mut linear = OrderedMap::new();
        linear.insert("id".to_owned(), 1);
        linear.insert("title".to_owned(), 2);
        linear.insert("score".to_owned(), 3);
        assert_eq!(a, linear);
        assert_eq!(linear, a);
        assert_ne!(a, b);

        // In-place value updates keep KeyedValues without materializing.
        a.set_value_at(1, 22);
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        assert_eq!(a.get("title"), Some(&22));
        *a.get_mut("score").unwrap() = 33;
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        assert_eq!(a.insert("id".to_owned(), 11), Some(1));
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        for (_, v) in a.iter_mut() {
            *v += 1;
        }
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        assert_eq!(a.values().copied().collect::<Vec<_>>(), vec![12, 23, 34]);
        assert_eq!(a.take_owned("title", 0), Ok(23));
        assert!(matches!(a.repr, MapRepr::KeyedValues(_)));
        assert_eq!(a.get("title"), Some(&0));

        // Cloning shares the Arc<[String]> keys; mutating clone doesn't affect original.
        let mut cloned = a.clone();
        assert!(matches!(cloned.repr, MapRepr::KeyedValues(_)));
        assert_eq!(cloned.insert("extra".to_owned(), 99), None);
        assert!(matches!(cloned.repr, MapRepr::Linear(_)));
        assert_eq!(cloned.len(), 4);
        assert_eq!(a.len(), 3);
        assert_eq!(b.get("id"), Some(&10));

        // shift_remove materializes cleanly.
        let mut c = b.clone();
        assert_eq!(c.shift_remove("title"), Some(20));
        assert!(matches!(c.repr, MapRepr::Linear(_)));
        assert_eq!(
            c.iter().map(|(k, &v)| (k.as_str(), v)).collect::<Vec<_>>(),
            vec![("id", 10), ("score", 30)]
        );
        assert_eq!(b.len(), 3);

        // Truncate stays KeyedValues and drops trailing keys from view.
        let mut d = b.clone();
        d.truncate(2);
        assert!(matches!(d.repr, MapRepr::KeyedValues(_)));
        assert_eq!(d.len(), 2);
        assert_eq!(d.get("score"), None);
        assert_eq!(d.get_str("score"), None);

        // JSON serialization works on KeyedValues.
        let val = crate::Value::Object(OrderedMap::from_shared_keys(
            Arc::clone(&keys),
            vec![
                crate::Value::Int(7),
                crate::Value::from("hi"),
                crate::Value::Boolean(true),
            ],
        ));
        assert_eq!(
            val.to_json_string(),
            r#"{"id":7,"title":"hi","score":true}"#
        );

        // Empty and > INDEX_THRESHOLD fallbacks preserve invariants.
        let empty: OrderedMap<String, i32> = OrderedMap::from_shared_keys(Arc::from([]), vec![]);
        assert!(empty.is_empty());
        assert_mode_invariant(&empty);

        let big_keys: Arc<[String]> = (0..=INDEX_THRESHOLD).map(|i| format!("k{i}")).collect();
        let big_vals: Vec<usize> = (0..=INDEX_THRESHOLD).collect();
        let big = OrderedMap::from_shared_keys(big_keys, big_vals);
        assert!(matches!(big.repr, MapRepr::Hashed(_)));
        assert_mode_invariant(&big);
        assert_eq!(big.get("k12"), Some(&12));
    }

    #[test]
    fn into_shared_and_clone_shared_with_preserve_cow_isolation() {
        let mut linear = OrderedMap::new();
        linear.insert("a".to_owned(), 1);
        linear.insert("b".to_owned(), 2);
        let shared = linear.into_shared();
        assert!(shared.is_shared_or_projected());
        assert_mode_invariant(&shared);

        let mut copy = shared.clone();
        assert_eq!(copy.insert("c".to_owned(), 3), None);
        assert_eq!(copy.len(), 3);
        assert_eq!(shared.len(), 2);
        assert_eq!(shared.get("c"), None);

        // Empty and large maps keep valid representations.
        let empty = OrderedMap::<String, i32>::new().into_shared();
        assert!(empty.is_empty());
        assert_mode_invariant(&empty);

        let mut large = OrderedMap::new();
        for i in 0..=INDEX_THRESHOLD {
            large.insert(format!("k{i}"), i);
        }
        let large_after = large.into_shared();
        assert!(matches!(large_after.repr, MapRepr::Hashed(_)));
        assert_mode_invariant(&large_after);

        // clone_shared_with maps values directly into a SharedSlice.
        let mut src = OrderedMap::new();
        src.insert("x".to_owned(), 10);
        src.insert("y".to_owned(), 20);
        let mapped = src.clone_shared_with(|v| v * 2);
        assert!(mapped.is_shared_or_projected());
        assert_eq!(mapped.get("x"), Some(&20));
        assert_eq!(mapped.get("y"), Some(&40));
        assert_eq!(src.get("x"), Some(&10));
    }
}
