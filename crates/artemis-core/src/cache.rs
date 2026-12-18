//! Bounded, concurrent parse & validation cache ([`DocumentCache`]).
//!
//! Caches validated `Arc<artemis_parser::Document>` ASTs so repeated requests
//! skip both lexing/parsing and built-in GraphQL validation (plus any inner
//! [`ValidationCacheability::DocumentOnly`] rules such as
//! [`crate::MaxDepthInstrumentation`] and [`crate::MaxComplexityInstrumentation`]),
//! while still running [`ValidationCacheability::PerRequest`] validation hooks
//! and the built-in execution depth guard (`ExecutionRequest::max_depth`).
//!
//! Built entirely on the public [`Instrumentation`] hooks (`wrap_parse`
//! returning [`ParseResult::validated`] and `wrap_validate` caching on miss)
//! with zero external dependencies and no `unsafe`.
//!
//! # Concurrency and eviction
//!
//! Entries are partitioned across power-of-two shards (up to 32) behind
//! cache-line-aligned per-shard [`RwLock`]s with thread-striped atomic
//! hit/miss counters. Cache hits take only a shared read lock and check a
//! single packed atomic metadata byte (avoiding cache-line writes once hot),
//! so concurrent hits avoid counter and cross-shard false sharing.
//!
//! Memory is bounded by three limits in [`DocumentCacheConfig`]:
//! - `max_entries`: total entry cap across all shards;
//! - `max_bytes`: total tracked source bytes across all shards;
//! - `max_document_bytes`: single-document size threshold above which documents
//!   are never cached.
//!
//! Only valid documents are cached (parse and validation errors are not cached,
//! preventing negative-cache pollution and cross-request leakage of
//! request-dependent validation rejections). When a shard is full, a
//! TinyLFU-style doorkeeper Bloom filter + 4-bit Count-Min Sketch guards a
//! CLOCK eviction hand: one-shot flood queries are rejected at the doorkeeper
//! without decaying resident frequencies or evicting hot entries, while
//! genuinely repeated new queries age out idle entries and replace them.
//!
//! # Keying for persisted operations / APQ
//!
//! Besides automatic source-text caching via [`Instrumentation`], callers can
//! look up and insert validated documents by a caller-supplied 32-byte SHA-256
//! digest ([`DocumentCache::get_by_sha256`], [`DocumentCache::insert_by_sha256`],
//! [`DocumentKey::Sha256`]), sharing the same memory bounds and eviction policy.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::BuildHasher;
use std::mem;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use artemis_parser as ast;

use crate::instrumentation::{
    Instrumentation, InstrumentationPhases, NextParse, NextValidate, ParseContext, ParseResult,
    ValidateContext, ValidateResult, ValidationCacheability,
};

/// Default maximum number of cached documents (`1,024`).
pub const DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES: usize = 1_024;

/// Default maximum total tracked source bytes across all cached documents
/// (`4 MiB`).
pub const DEFAULT_DOCUMENT_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Default maximum single-document source length eligible for caching
/// (`64 KiB`).
pub const DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES: usize = 64 * 1024;

/// Maximum 4-bit saturating frequency counter value.
const MAX_FREQ: u8 = 15;

/// Bit in [`Entry`] `meta` indicating the entry was accessed since the last
/// CLOCK sweep.
const VISITED_BIT: u8 = 0x80;

/// Packed `meta` value for a visited, frequency-saturated hot entry.
const HOT_META: u8 = VISITED_BIT | MAX_FREQ;

/// Maximum number of independent cache shards.
const MAX_SHARDS: usize = 32;

/// Minimum entries per shard before increasing the shard count.
const MIN_ENTRIES_PER_SHARD: usize = 16;

/// Number of cache-line-padded hit/miss counter stripes (power of two).
const COUNTER_STRIPES: usize = 16;

static NEXT_COUNTER_STRIPE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_COUNTER_STRIPE: usize =
        NEXT_COUNTER_STRIPE.fetch_add(1, Ordering::Relaxed) & (COUNTER_STRIPES - 1);
}

#[repr(align(128))]
struct CounterStripe {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl CounterStripe {
    const fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }
}

#[inline]
fn current_stripe_idx() -> usize {
    THREAD_COUNTER_STRIPE.with(|&idx| idx)
}

/// Configuration bounds for [`DocumentCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocumentCacheConfig {
    /// Maximum number of cached documents across all shards (default `1,024`).
    pub max_entries: usize,
    /// Maximum total tracked source bytes across all cached documents
    /// (default `4 MiB`).
    pub max_bytes: usize,
    /// Maximum source size in bytes of any single document that will be cached
    /// (default `64 KiB`). Larger documents bypass the cache so a single huge
    /// query cannot displace hundreds of small ones.
    pub max_document_bytes: usize,
}

impl Default for DocumentCacheConfig {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES,
            max_bytes: DEFAULT_DOCUMENT_CACHE_MAX_BYTES,
            max_document_bytes: DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES,
        }
    }
}

impl DocumentCacheConfig {
    /// Create a configuration with the default bounds.
    pub const fn new() -> Self {
        Self {
            max_entries: DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES,
            max_bytes: DEFAULT_DOCUMENT_CACHE_MAX_BYTES,
            max_document_bytes: DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES,
        }
    }

    /// Set the maximum number of cached documents across all shards.
    pub const fn max_entries(mut self, max_entries: usize) -> Self {
        self.max_entries = max_entries;
        self
    }

    /// Set the maximum total tracked source bytes across all cached documents.
    pub const fn max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Set the single-document source byte threshold above which documents are
    /// not cached.
    pub const fn max_document_bytes(mut self, max_document_bytes: usize) -> Self {
        self.max_document_bytes = max_document_bytes;
        self
    }
}

/// Key identifying an entry in [`DocumentCache`].
///
/// Automatic caching through [`Instrumentation`] uses [`DocumentKey::Source`].
/// Persisted operations and APQ extensions can key entries directly by their
/// 32-byte SHA-256 digest via [`DocumentKey::Sha256`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DocumentKey {
    /// Keyed by exact GraphQL document source text.
    Source(Arc<str>),
    /// Keyed by a caller-supplied 32-byte SHA-256 digest.
    Sha256([u8; 32]),
}

impl DocumentKey {
    /// Construct a source-text key.
    pub fn source(source: impl Into<Arc<str>>) -> Self {
        Self::Source(source.into())
    }

    /// Construct a SHA-256 digest key from raw bytes.
    pub const fn sha256(digest: [u8; 32]) -> Self {
        Self::Sha256(digest)
    }

    /// Parse a 64-character ASCII hexadecimal SHA-256 string (case-insensitive)
    /// into a [`DocumentKey::Sha256`]. Returns `None` if `hex` is not 64 valid
    /// hex digits.
    pub fn from_sha256_hex(hex: &str) -> Option<Self> {
        crate::sha256::decode_hex(hex).map(Self::Sha256)
    }

    /// Return the source string if this is [`DocumentKey::Source`].
    pub fn as_source(&self) -> Option<&str> {
        match self {
            Self::Source(s) => Some(s),
            Self::Sha256(_) => None,
        }
    }

    /// Return the 32-byte digest if this is [`DocumentKey::Sha256`].
    pub const fn as_sha256(&self) -> Option<&[u8; 32]> {
        match self {
            Self::Source(_) => None,
            Self::Sha256(digest) => Some(digest),
        }
    }
}

/// Point-in-time snapshot of [`DocumentCache`] occupancy and counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DocumentCacheStats {
    /// Current number of cached documents.
    pub entries: usize,
    /// Current total tracked source bytes of cached documents.
    pub bytes: usize,
    /// Cumulative cache hits.
    pub hits: u64,
    /// Cumulative cache misses.
    pub misses: u64,
    /// Cumulative admitted insertions (including in-place updates).
    pub insertions: u64,
    /// Cumulative evicted entries.
    pub evictions: u64,
    /// Cumulative insertions skipped because the document exceeded the
    /// configured byte limit (`max_document_bytes` or shard `max_bytes`).
    pub rejected_too_large: u64,
    /// Cumulative insertions declined by the admission filter when full (or
    /// when configured with zero capacity and the document fits the configured
    /// byte limits).
    pub rejected_by_admission: u64,
}

/// Cache-level storage mode for [`cache_insert_gate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CacheMode {
    Disabled,
    Enabled,
}

/// Whether a candidate's weight fits within `max_cacheable_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WeightFit {
    WithinLimit,
    ExceedsLimit,
}

/// Action chosen by [`cache_insert_gate`] before acquiring a shard lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CacheGateAction {
    ProceedToShard,
    RejectTooLarge,
    RejectByAdmission,
}

/// Pure transition table for the cache-level pre-shard insert gate.
///
/// Matches `CacheGate(mode, fit)` in `spec/DocumentCacheTable.tla` row for row
/// across all 4 `(CacheMode, WeightFit)` pairs.
const fn cache_insert_gate(mode: CacheMode, fit: WeightFit) -> CacheGateAction {
    match (mode, fit) {
        (_, WeightFit::ExceedsLimit) => CacheGateAction::RejectTooLarge,
        (CacheMode::Disabled, WeightFit::WithinLimit) => CacheGateAction::RejectByAdmission,
        (CacheMode::Enabled, WeightFit::WithinLimit) => CacheGateAction::ProceedToShard,
    }
}

/// Explicit storage state of [`DocumentCache`], replacing the implicit
/// `shards.is_empty()` / `disabled_rejected` combination.
enum CacheStorage {
    Disabled {
        rejected_too_large: AtomicU64,
        rejected_by_admission: AtomicU64,
    },
    Enabled {
        shard_mask: usize,
        shards: Box<[CacheShard]>,
    },
}

/// Bounded, sharded, concurrent parse & validation cache for GraphQL documents.
///
/// Bind one `DocumentCache` instance to a single [`crate::Schema`]: because
/// cached entries skip built-in GraphQL validation (and inner
/// [`ValidationCacheability::DocumentOnly`] hooks), sharing one instance across
/// two different schemas would reuse validation results from the wrong schema.
///
/// See the [module documentation](self) for eviction, concurrency, and
/// validation-reuse guarantees.
pub struct DocumentCache {
    /// Thread-striped, cache-line-aligned hit and miss counters so concurrent
    /// hits on the same shard never bounce counter cache lines or false-share
    /// with the shard `RwLock` or `Arc` refcount.
    counters: [CounterStripe; COUNTER_STRIPES],
    config: DocumentCacheConfig,
    /// Precomputed `config.max_document_bytes.min(config.max_bytes)`, preserved
    /// even when the cache is disabled so rejections are classified accurately.
    max_cacheable_bytes: usize,
    hasher: FastKeyedHasher,
    storage: CacheStorage,
}

impl Default for DocumentCache {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for DocumentCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stats = self.stats();
        f.debug_struct("DocumentCache")
            .field("config", &self.config)
            .field("shards", &self.shards().len())
            .field("entries", &stats.entries)
            .field("bytes", &stats.bytes)
            .field("hits", &stats.hits)
            .field("misses", &stats.misses)
            .finish_non_exhaustive()
    }
}

impl DocumentCache {
    /// Create a cache with the default [`DocumentCacheConfig`].
    pub fn new() -> Self {
        Self::with_config(DocumentCacheConfig::default())
    }

    /// Create a cache with a custom [`DocumentCacheConfig`].
    pub fn with_config(config: DocumentCacheConfig) -> Self {
        let hasher = FastKeyedHasher::new();
        let counters = [const { CounterStripe::new() }; COUNTER_STRIPES];
        let max_cacheable_bytes = config.max_document_bytes.min(config.max_bytes);
        if config.max_entries == 0 || max_cacheable_bytes == 0 {
            return Self {
                counters,
                config,
                max_cacheable_bytes,
                hasher,
                storage: CacheStorage::Disabled {
                    rejected_too_large: AtomicU64::new(0),
                    rejected_by_admission: AtomicU64::new(0),
                },
            };
        }

        let num_shards =
            choose_shard_count(config.max_entries, config.max_bytes, max_cacheable_bytes);
        let base_entries = config.max_entries / num_shards;
        let rem_entries = config.max_entries % num_shards;
        let base_bytes = config.max_bytes / num_shards;
        let rem_bytes = config.max_bytes % num_shards;

        let mut shards = Vec::with_capacity(num_shards);
        for i in 0..num_shards {
            let max_entries = base_entries + usize::from(i < rem_entries);
            let max_bytes = base_bytes + usize::from(i < rem_bytes);
            shards.push(CacheShard::new(max_entries, max_bytes));
        }

        Self {
            counters,
            config,
            max_cacheable_bytes,
            hasher,
            storage: CacheStorage::Enabled {
                shard_mask: num_shards - 1,
                shards: shards.into_boxed_slice(),
            },
        }
    }

    /// The cache's configuration.
    #[inline]
    pub const fn config(&self) -> &DocumentCacheConfig {
        &self.config
    }

    /// Look up a cached validated document by its GraphQL source text.
    ///
    /// Takes only a shared read lock on one shard and performs no heap
    /// allocations.
    pub fn get(&self, source: &str) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            self.record_miss();
            return None;
        };
        if source.len() > self.max_cacheable_bytes {
            self.record_miss();
            return None;
        }
        let hash = self.hasher.hash_source(source);
        let shard = shard_for(shards, *shard_mask, hash);
        let guard = shard.read();
        if let Some(entry) = guard.find_source(hash, source) {
            entry.record_hit();
            let doc = Arc::clone(entry.doc());
            drop(guard);
            self.record_hit();
            return Some(doc);
        }
        drop(guard);
        self.record_miss();
        None
    }

    /// Look up a cached validated document by a caller-supplied 32-byte SHA-256
    /// digest (for persisted operations and APQ).
    ///
    /// Takes only a shared read lock on one shard and performs no heap
    /// allocations.
    pub fn get_by_sha256(&self, digest: &[u8; 32]) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            self.record_miss();
            return None;
        };
        let key_hash = self.hasher.hash_sha256(digest);
        let shard = shard_for(shards, *shard_mask, key_hash);
        let guard = shard.read();
        if let Some(entry) = guard.find_sha256(key_hash, digest) {
            entry.record_hit();
            let doc = Arc::clone(entry.doc());
            drop(guard);
            self.record_hit();
            return Some(doc);
        }
        drop(guard);
        self.record_miss();
        None
    }

    /// Look up a cached validated document by [`DocumentKey`].
    pub fn get_by_key(&self, key: &DocumentKey) -> Option<Arc<ast::Document>> {
        match key {
            DocumentKey::Source(s) => self.get(s),
            DocumentKey::Sha256(h) => self.get_by_sha256(h),
        }
    }

    /// Check whether `source` is currently cached without recording a hit/miss
    /// or updating eviction frequency metadata.
    pub fn peek(&self, source: &str) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        if source.len() > self.max_cacheable_bytes {
            return None;
        }
        let hash = self.hasher.hash_source(source);
        let guard = shard_for(shards, *shard_mask, hash).read();
        guard.find_source(hash, source).map(|e| Arc::clone(e.doc()))
    }

    /// Check whether a SHA-256 digest is currently cached without recording a
    /// hit/miss or updating eviction frequency metadata.
    pub fn peek_by_sha256(&self, digest: &[u8; 32]) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        let key_hash = self.hasher.hash_sha256(digest);
        let guard = shard_for(shards, *shard_mask, key_hash).read();
        guard
            .find_sha256(key_hash, digest)
            .map(|e| Arc::clone(e.doc()))
    }

    /// Insert a validated document keyed by its GraphQL source text.
    ///
    /// Returns `true` if the entry was admitted into the cache, or `false` if
    /// it exceeded the configured size limits or was declined by the admission
    /// filter when the shard was full.
    pub fn insert(&self, source: impl Into<Arc<str>>, document: Arc<ast::Document>) -> bool {
        let source: Arc<str> = source.into();
        let weight = source.len();
        self.insert_by_key(DocumentKey::Source(source), weight, document)
    }

    /// Insert a validated document keyed by a borrowed source string, deferring
    /// the `Arc<str>` allocation until the entry is actually admitted.
    fn insert_source_str(&self, source: &str, document: Arc<ast::Document>) -> bool {
        let weight = source.len();
        let Some((shards, shard_mask)) = self.check_insert_gate(weight) else {
            return false;
        };

        let key_hash = self.hasher.hash_source(source);
        let shard = shard_for(shards, shard_mask, key_hash);
        let mut guard = shard.write();
        let outcome = guard.insert_inner(
            InsertKey::BorrowedSource(source),
            key_hash,
            weight,
            document,
        );
        drop(guard);
        record_insert_outcome(shard, outcome)
    }

    /// Insert a validated document keyed by a caller-supplied 32-byte SHA-256
    /// digest.
    ///
    /// `source_bytes` is the byte length of the document's source text, charged
    /// against [`DocumentCacheConfig::max_document_bytes`] and
    /// [`DocumentCacheConfig::max_bytes`] consistently with source-keyed
    /// entries.
    pub fn insert_by_sha256(
        &self,
        digest: [u8; 32],
        source_bytes: usize,
        document: Arc<ast::Document>,
    ) -> bool {
        self.insert_by_key(DocumentKey::Sha256(digest), source_bytes, document)
    }

    /// Insert a validated document under an explicit [`DocumentKey`], charging
    /// `weight_bytes` against the cache's byte bounds.
    pub fn insert_by_key(
        &self,
        key: DocumentKey,
        weight_bytes: usize,
        document: Arc<ast::Document>,
    ) -> bool {
        let Some((shards, shard_mask)) = self.check_insert_gate(weight_bytes) else {
            return false;
        };

        let (key_hash, insert_key) = match key {
            DocumentKey::Source(s) => (self.hasher.hash_source(&s), InsertKey::OwnedSource(s)),
            DocumentKey::Sha256(h) => (self.hasher.hash_sha256(&h), InsertKey::Sha256(h)),
        };
        let shard = shard_for(shards, shard_mask, key_hash);
        let mut guard = shard.write();
        let outcome = guard.insert_inner(insert_key, key_hash, weight_bytes, document);
        drop(guard);
        record_insert_outcome(shard, outcome)
    }

    /// Remove the entry keyed by `source`, returning its document if present.
    pub fn remove(&self, source: &str) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        let hash = self.hasher.hash_source(source);
        let shard = shard_for(shards, *shard_mask, hash);
        let mut guard = shard.write();
        let slot_idx = guard.find_source_idx(hash, source)?;
        guard.remove_at(slot_idx)
    }

    /// Remove the entry keyed by a SHA-256 digest, returning its document if
    /// present.
    pub fn remove_by_sha256(&self, digest: &[u8; 32]) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        let key_hash = self.hasher.hash_sha256(digest);
        let shard = shard_for(shards, *shard_mask, key_hash);
        let mut guard = shard.write();
        let slot_idx = guard.find_sha256_idx(key_hash, digest)?;
        guard.remove_at(slot_idx)
    }

    /// Remove all cached entries across all shards (cumulative hit/miss
    /// counters are preserved).
    pub fn clear(&self) {
        for shard in self.shards() {
            shard.write().clear();
        }
    }

    /// Current number of cached documents across all shards.
    pub fn len(&self) -> usize {
        self.shards().iter().map(|s| s.read().len).sum()
    }

    /// `true` if no documents are currently cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current total tracked source bytes across all cached documents.
    pub fn bytes(&self) -> usize {
        self.shards().iter().map(|s| s.read().bytes).sum()
    }

    /// Snapshot of current occupancy and cumulative counters across all shards.
    pub fn stats(&self) -> DocumentCacheStats {
        let mut out = DocumentCacheStats::default();
        for stripe in &self.counters {
            out.hits += stripe.hits.load(Ordering::Relaxed);
            out.misses += stripe.misses.load(Ordering::Relaxed);
        }
        match &self.storage {
            CacheStorage::Disabled {
                rejected_too_large,
                rejected_by_admission,
            } => {
                out.rejected_too_large = rejected_too_large.load(Ordering::Relaxed);
                out.rejected_by_admission = rejected_by_admission.load(Ordering::Relaxed);
            }
            CacheStorage::Enabled { shards, .. } => {
                for shard in shards {
                    let guard = shard.read();
                    out.entries += guard.len;
                    out.bytes += guard.bytes;
                    drop(guard);
                    out.insertions += shard.insertions.load(Ordering::Relaxed);
                    out.evictions += shard.evictions.load(Ordering::Relaxed);
                    out.rejected_too_large += shard.rejected_too_large.load(Ordering::Relaxed);
                    out.rejected_by_admission +=
                        shard.rejected_by_admission.load(Ordering::Relaxed);
                }
            }
        }
        out
    }

    #[inline]
    fn shards(&self) -> &[CacheShard] {
        match &self.storage {
            CacheStorage::Disabled { .. } => &[],
            CacheStorage::Enabled { shards, .. } => shards,
        }
    }

    #[inline]
    fn check_insert_gate(&self, weight: usize) -> Option<(&[CacheShard], usize)> {
        let fit = if weight > self.max_cacheable_bytes {
            WeightFit::ExceedsLimit
        } else {
            WeightFit::WithinLimit
        };
        match &self.storage {
            CacheStorage::Disabled {
                rejected_too_large,
                rejected_by_admission,
            } => {
                match cache_insert_gate(CacheMode::Disabled, fit) {
                    CacheGateAction::RejectTooLarge => {
                        rejected_too_large.fetch_add(1, Ordering::Relaxed);
                    }
                    CacheGateAction::RejectByAdmission => {
                        rejected_by_admission.fetch_add(1, Ordering::Relaxed);
                    }
                    CacheGateAction::ProceedToShard => {
                        unreachable!("disabled cache never proceeds to shard")
                    }
                }
                None
            }
            CacheStorage::Enabled { shard_mask, shards } => {
                match cache_insert_gate(CacheMode::Enabled, fit) {
                    CacheGateAction::ProceedToShard => Some((shards, *shard_mask)),
                    CacheGateAction::RejectTooLarge => {
                        shards[0].rejected_too_large.fetch_add(1, Ordering::Relaxed);
                        None
                    }
                    CacheGateAction::RejectByAdmission => {
                        unreachable!("enabled cache gate never rejects by admission")
                    }
                }
            }
        }
    }

    #[inline]
    fn record_hit(&self) {
        self.counters[current_stripe_idx()]
            .hits
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn record_miss(&self) {
        self.counters[current_stripe_idx()]
            .misses
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
fn shard_for(shards: &[CacheShard], shard_mask: usize, hash: u64) -> &CacheShard {
    // Use the top bits for shard routing so the shard index is independent
    // of the low bits used by the shard's table, doorkeeper, and sketch.
    #[allow(clippy::cast_possible_truncation)]
    let idx = ((hash >> 56) as usize) & shard_mask;
    &shards[idx]
}

impl Instrumentation for DocumentCache {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
    }

    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if !ctx.source.is_empty()
            && let Some(doc) = self.get(ctx.source)
        {
            return ParseResult::validated(doc);
        }
        next.run(ctx)
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        let result = next.run(ctx);
        // Do not store under `ctx.source` if an inner parse hook (such as a
        // persisted-operations extension resolving a hash-only request whose
        // `ctx.source` is empty) already served a validated document.
        if !ctx.already_validated()
            && result.is_ok()
            && let (Some(source), Some(doc)) = (ctx.source, ctx.document_arc())
            && !source.is_empty()
        {
            self.insert_source_str(source, Arc::clone(doc));
        }
        result
    }
}

// ---------------------------------------------------------------------------
// Internal sharded storage, TinyLFU doorkeeper + sketch, and CLOCK eviction
// ---------------------------------------------------------------------------

/// Choose the largest power-of-two shard count in `1..=MAX_SHARDS` such that
/// each shard can hold at least [`MIN_ENTRIES_PER_SHARD`] entries and at least
/// one `max_document_bytes`-sized document.
const fn choose_shard_count(
    max_entries: usize,
    max_bytes: usize,
    max_document_bytes: usize,
) -> usize {
    let by_entries = max_entries / MIN_ENTRIES_PER_SHARD;
    let by_bytes = match max_bytes.checked_div(max_document_bytes) {
        Some(n) => n,
        None => 1,
    };
    let cap = if by_entries < by_bytes {
        by_entries
    } else {
        by_bytes
    };
    let cap = if cap < MAX_SHARDS { cap } else { MAX_SHARDS };
    if cap <= 1 {
        1
    } else {
        1usize << (usize::BITS - 1 - cap.leading_zeros())
    }
}

/// Per-cache keyed 128-bit folded-multiply hasher seeded from
/// [`RandomState`] (OS entropy) for `HashDoS` resistance without `SipHash`'s
/// per-block serial ARX latency.
#[derive(Clone, Copy)]
struct FastKeyedHasher {
    s0: u64,
    s1: u64,
    s2: u64,
    s3: u64,
}

impl FastKeyedHasher {
    fn new() -> Self {
        // Draw two independent `RandomState` instances (256 bits of OS-seeded
        // entropy) and derive four odd, well-mixed 64-bit secrets.
        let r1 = RandomState::new();
        let r2 = RandomState::new();
        let derive = |r: &RandomState, tag: u64| -> u64 { mix64(r.hash_one(tag)) | 1 };
        Self {
            s0: derive(&r1, 0x9E37_79B9_7F4A_7C15),
            s1: derive(&r1, 0xBF58_476D_1CE4_E5B9),
            s2: derive(&r2, 0x94D0_49BB_1331_11EB),
            s3: derive(&r2, 0xD6E8_FEB8_6659_FD93),
        }
    }

    #[inline]
    fn hash_source(&self, source: &str) -> u64 {
        let bytes = source.as_bytes();
        let len = bytes.len();
        if len >= 16 {
            let mut acc1 = self.s0 ^ (len as u64);
            let mut acc2 = self.s1;
            let mut rem = bytes;
            while rem.len() >= 32 {
                let a = read_u64_le(&rem[0..8]);
                let b = read_u64_le(&rem[8..16]);
                let c = read_u64_le(&rem[16..24]);
                let d = read_u64_le(&rem[24..32]);
                acc1 = folded_multiply(acc1 ^ a, (self.s2 ^ b) | 1);
                acc2 = folded_multiply(acc2 ^ c, (self.s3 ^ d) | 1);
                rem = &rem[32..];
            }
            if rem.len() >= 16 {
                let a = read_u64_le(&rem[0..8]);
                let b = read_u64_le(&rem[8..16]);
                acc1 = folded_multiply(acc1 ^ a, (self.s2 ^ b) | 1);
                rem = &rem[16..];
            }
            if !rem.is_empty() {
                let a = read_u64_le(&bytes[len - 16..len - 8]);
                let b = read_u64_le(&bytes[len - 8..len]);
                acc2 = folded_multiply(acc2 ^ a, (self.s3 ^ b) | 1);
            }
            return folded_multiply(acc1 ^ self.s1, (acc2 ^ self.s0) | 1);
        }

        let (a, b) = if len >= 8 {
            (read_u64_le(&bytes[0..8]), read_u64_le(&bytes[len - 8..len]))
        } else if len >= 4 {
            (
                u64::from(read_u32_le(&bytes[0..4])),
                u64::from(read_u32_le(&bytes[len - 4..len])),
            )
        } else if len > 0 {
            let lo = u64::from(bytes[0])
                | (u64::from(bytes[len >> 1]) << 8)
                | (u64::from(bytes[len - 1]) << 16);
            (lo, len as u64)
        } else {
            (0, 0)
        };
        let h = folded_multiply(a ^ self.s0 ^ (len as u64), b ^ self.s1);
        folded_multiply(h ^ self.s2, self.s3)
    }

    #[inline]
    fn hash_sha256(&self, digest: &[u8; 32]) -> u64 {
        let a = read_u64_le(&digest[0..8]);
        let b = read_u64_le(&digest[8..16]);
        let c = read_u64_le(&digest[16..24]);
        let d = read_u64_le(&digest[24..32]);
        let h1 = folded_multiply(a ^ self.s0 ^ 0x9E37_79B9_7F4A_7C15, b ^ self.s1);
        let h2 = folded_multiply(c ^ self.s2, d ^ self.s3);
        folded_multiply(h1 ^ self.s3, h2 ^ self.s0)
    }
}

#[inline]
fn read_u64_le(slice: &[u8]) -> u64 {
    let arr: [u8; 8] = slice.try_into().expect("8-byte chunk");
    u64::from_le_bytes(arr)
}

#[inline]
fn read_u32_le(slice: &[u8]) -> u32 {
    let arr: [u8; 4] = slice.try_into().expect("4-byte chunk");
    u32::from_le_bytes(arr)
}

#[inline]
#[allow(clippy::cast_possible_truncation)]
const fn folded_multiply(x: u64, y: u64) -> u64 {
    let full = (x as u128).wrapping_mul(y as u128);
    (full as u64) ^ ((full >> 64) as u64)
}

#[repr(align(128))]
struct CacheShard {
    inner: RwLock<ShardState>,
    insertions: AtomicU64,
    evictions: AtomicU64,
    rejected_too_large: AtomicU64,
    rejected_by_admission: AtomicU64,
}

const _: () = assert!(mem::align_of::<CacheShard>() == 128);

impl CacheShard {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            inner: RwLock::new(ShardState::new(max_entries, max_bytes)),
            insertions: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            rejected_too_large: AtomicU64::new(0),
            rejected_by_admission: AtomicU64::new(0),
        }
    }

    #[inline]
    fn read(&self) -> std::sync::RwLockReadGuard<'_, ShardState> {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[inline]
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, ShardState> {
        self.inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[inline]
fn record_insert_outcome(shard: &CacheShard, outcome: InsertOutcome) -> bool {
    match outcome {
        InsertOutcome::Admitted { evicted } => {
            shard.insertions.fetch_add(1, Ordering::Relaxed);
            if evicted > 0 {
                shard.evictions.fetch_add(evicted as u64, Ordering::Relaxed);
            }
            true
        }
        InsertOutcome::RejectedTooLarge => {
            shard.rejected_too_large.fetch_add(1, Ordering::Relaxed);
            false
        }
        InsertOutcome::RejectedByAdmission => {
            shard.rejected_by_admission.fetch_add(1, Ordering::Relaxed);
            false
        }
    }
}

enum InsertKey<'a> {
    BorrowedSource(&'a str),
    OwnedSource(Arc<str>),
    Sha256([u8; 32]),
}

/// Flat open-addressed table entry, serving simultaneously as the hash bucket
/// and the CLOCK ring slot.
enum Entry {
    Empty,
    Source {
        hash: u64,
        source: Arc<str>,
        doc: Arc<ast::Document>,
        weight: usize,
        meta: AtomicU8,
    },
    Sha256 {
        hash: u64,
        digest: [u8; 32],
        doc: Arc<ast::Document>,
        weight: usize,
        meta: AtomicU8,
    },
}

const _: () = assert!(mem::size_of::<Entry>() <= 64);

impl Entry {
    #[inline]
    fn from_insert_key(
        key: InsertKey<'_>,
        hash: u64,
        weight: usize,
        doc: Arc<ast::Document>,
        initial_freq: u8,
    ) -> Self {
        let meta = AtomicU8::new(VISITED_BIT | initial_freq.clamp(1, MAX_FREQ));
        match key {
            InsertKey::BorrowedSource(s) => Self::Source {
                hash,
                source: Arc::from(s),
                doc,
                weight,
                meta,
            },
            InsertKey::OwnedSource(source) => Self::Source {
                hash,
                source,
                doc,
                weight,
                meta,
            },
            InsertKey::Sha256(digest) => Self::Sha256 {
                hash,
                digest,
                doc,
                weight,
                meta,
            },
        }
    }

    #[inline]
    const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    fn hash(&self) -> u64 {
        match self {
            Self::Source { hash, .. } | Self::Sha256 { hash, .. } => *hash,
            Self::Empty => 0,
        }
    }

    #[inline]
    fn doc(&self) -> &Arc<ast::Document> {
        match self {
            Self::Source { doc, .. } | Self::Sha256 { doc, .. } => doc,
            Self::Empty => unreachable!("empty entry has no document"),
        }
    }

    #[inline]
    fn into_doc(self) -> Option<Arc<ast::Document>> {
        match self {
            Self::Source { doc, .. } | Self::Sha256 { doc, .. } => Some(doc),
            Self::Empty => None,
        }
    }

    #[inline]
    fn weight(&self) -> usize {
        match self {
            Self::Source { weight, .. } | Self::Sha256 { weight, .. } => *weight,
            Self::Empty => 0,
        }
    }

    #[inline]
    fn meta(&self) -> &AtomicU8 {
        match self {
            Self::Source { meta, .. } | Self::Sha256 { meta, .. } => meta,
            Self::Empty => unreachable!("empty entry has no meta"),
        }
    }

    /// Record a cache hit under a shared read lock, avoiding dirty writes once
    /// the entry is already marked visited and saturated at [`MAX_FREQ`].
    #[inline]
    fn record_hit(&self) {
        let meta = self.meta();
        let m = meta.load(Ordering::Relaxed);
        if m != HOT_META {
            let f = (m & 0x0F).saturating_add(1).min(MAX_FREQ);
            meta.store(VISITED_BIT | f, Ordering::Relaxed);
        }
    }

    #[inline]
    fn update_in_place(&mut self, weight: usize, new_doc: Arc<ast::Document>) {
        match self {
            Self::Source {
                doc,
                weight: cur_weight,
                ..
            }
            | Self::Sha256 {
                doc,
                weight: cur_weight,
                ..
            } => {
                *cur_weight = weight;
                *doc = new_doc;
            }
            Self::Empty => unreachable!("cannot update empty entry"),
        }
        self.record_hit();
    }

    #[inline]
    fn update_in_place_with_freq(&mut self, weight: usize, new_doc: Arc<ast::Document>, freq: u8) {
        match self {
            Self::Source {
                doc,
                weight: cur_weight,
                meta,
                ..
            }
            | Self::Sha256 {
                doc,
                weight: cur_weight,
                meta,
                ..
            } => {
                *cur_weight = weight;
                *doc = new_doc;
                meta.store(VISITED_BIT | freq.clamp(1, MAX_FREQ), Ordering::Relaxed);
            }
            Self::Empty => unreachable!("cannot update empty entry"),
        }
    }
}

/// Explicit phase of a single [`ShardState::insert_inner`] operation.
///
/// The resident entry is never removed from `slots` while deciding admission or
/// sweeping for victims: `CheckingAdmissionResident` and `SweepingResident`
/// keep it intact until eviction succeeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertPhase {
    Evaluating,
    CheckingAdmissionAbsent,
    CheckingAdmissionResident,
    SweepingAbsent,
    SweepingResident,
    Done,
}

/// Events observed while executing [`ShardState::insert_inner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertEvent {
    ExceedsMaxBytes,
    ZeroEntryCap,
    ResidentFitsInPlace,
    AbsentFitsCold,
    ResidentNeedsEviction,
    AbsentNeedsEviction,
    CandidateOneShot,
    CandidateEligible,
    SweepFailed,
    SweepSucceeded,
}

/// Action returned by [`insert_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertAction {
    RejectTooLarge,
    RejectByAdmission,
    UpdateInPlace,
    AdmitCold,
    ConsultFilter,
    SweepAll,
    SweepExcludingResident,
    StoreNewAfterEvict,
    UpdateResidentAfterEvict,
    Invalid,
}

/// Pure transition table for [`ShardState::insert_inner`].
///
/// Matches `InsertTransition(p, ev)` in `spec/DocumentCacheTable.tla` row for
/// row across all 60 `(InsertPhase, InsertEvent)` pairs.
#[expect(clippy::match_same_arms)] // one row per row of the spec's table
const fn insert_transition(phase: InsertPhase, event: InsertEvent) -> (InsertPhase, InsertAction) {
    match (phase, event) {
        (InsertPhase::Evaluating, InsertEvent::ExceedsMaxBytes) => {
            (InsertPhase::Done, InsertAction::RejectTooLarge)
        }
        (InsertPhase::Evaluating, InsertEvent::ZeroEntryCap) => {
            (InsertPhase::Done, InsertAction::RejectByAdmission)
        }
        (InsertPhase::Evaluating, InsertEvent::ResidentFitsInPlace) => {
            (InsertPhase::Done, InsertAction::UpdateInPlace)
        }
        (InsertPhase::Evaluating, InsertEvent::AbsentFitsCold) => {
            (InsertPhase::Done, InsertAction::AdmitCold)
        }
        (InsertPhase::Evaluating, InsertEvent::AbsentNeedsEviction) => (
            InsertPhase::CheckingAdmissionAbsent,
            InsertAction::ConsultFilter,
        ),
        (InsertPhase::Evaluating, InsertEvent::ResidentNeedsEviction) => (
            InsertPhase::CheckingAdmissionResident,
            InsertAction::ConsultFilter,
        ),
        (InsertPhase::CheckingAdmissionAbsent, InsertEvent::CandidateOneShot) => {
            (InsertPhase::Done, InsertAction::RejectByAdmission)
        }
        (InsertPhase::CheckingAdmissionAbsent, InsertEvent::CandidateEligible) => {
            (InsertPhase::SweepingAbsent, InsertAction::SweepAll)
        }
        (InsertPhase::CheckingAdmissionResident, InsertEvent::CandidateOneShot) => {
            (InsertPhase::Done, InsertAction::RejectByAdmission)
        }
        (InsertPhase::CheckingAdmissionResident, InsertEvent::CandidateEligible) => (
            InsertPhase::SweepingResident,
            InsertAction::SweepExcludingResident,
        ),
        (InsertPhase::SweepingAbsent, InsertEvent::SweepFailed) => {
            (InsertPhase::Done, InsertAction::RejectByAdmission)
        }
        (InsertPhase::SweepingAbsent, InsertEvent::SweepSucceeded) => {
            (InsertPhase::Done, InsertAction::StoreNewAfterEvict)
        }
        (InsertPhase::SweepingResident, InsertEvent::SweepFailed) => {
            (InsertPhase::Done, InsertAction::RejectByAdmission)
        }
        (InsertPhase::SweepingResident, InsertEvent::SweepSucceeded) => {
            (InsertPhase::Done, InsertAction::UpdateResidentAfterEvict)
        }
        _ => (InsertPhase::Done, InsertAction::Invalid),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertOutcome {
    Admitted { evicted: usize },
    RejectedTooLarge,
    RejectedByAdmission,
}

struct ShardState {
    max_entries: usize,
    max_bytes: usize,
    len: usize,
    bytes: usize,
    /// Open-addressed linear-probing table (length is 0 or a power of two,
    /// kept at `<= 50%` load factor). Also serves as the CLOCK eviction ring.
    slots: Vec<Entry>,
    clock_hand: usize,
    /// Lazily allocated on the first full-shard admission so cold servers and
    /// shards that never saturate pay zero filter memory or startup allocs.
    admission: Option<Box<TinyLfuFilter>>,
}

impl ShardState {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            max_entries,
            max_bytes,
            len: 0,
            bytes: 0,
            slots: Vec::new(),
            clock_hand: 0,
            admission: None,
        }
    }

    fn clear(&mut self) {
        for slot in &mut self.slots {
            *slot = Entry::Empty;
        }
        self.len = 0;
        self.bytes = 0;
        self.clock_hand = 0;
        if let Some(filter) = &mut self.admission {
            filter.clear();
        }
    }

    #[inline]
    fn find_source(&self, key_hash: u64, source: &str) -> Option<&Entry> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut idx = (key_hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Entry::Empty => return None,
                entry @ Entry::Source {
                    hash, source: s, ..
                } if *hash == key_hash && s.as_ref() == source => {
                    return Some(entry);
                }
                _ => {
                    idx = (idx + 1) & mask;
                }
            }
        }
    }

    #[inline]
    fn find_source_idx(&self, key_hash: u64, source: &str) -> Option<usize> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut idx = (key_hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Entry::Empty => return None,
                Entry::Source {
                    hash, source: s, ..
                } if *hash == key_hash && s.as_ref() == source => {
                    return Some(idx);
                }
                _ => {
                    idx = (idx + 1) & mask;
                }
            }
        }
    }

    #[inline]
    fn find_sha256(&self, key_hash: u64, digest: &[u8; 32]) -> Option<&Entry> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut idx = (key_hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Entry::Empty => return None,
                entry @ Entry::Sha256 {
                    hash, digest: d, ..
                } if *hash == key_hash && d == digest => {
                    return Some(entry);
                }
                _ => {
                    idx = (idx + 1) & mask;
                }
            }
        }
    }

    #[inline]
    fn find_sha256_idx(&self, key_hash: u64, digest: &[u8; 32]) -> Option<usize> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut idx = (key_hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                Entry::Empty => return None,
                Entry::Sha256 {
                    hash, digest: d, ..
                } if *hash == key_hash && d == digest => {
                    return Some(idx);
                }
                _ => {
                    idx = (idx + 1) & mask;
                }
            }
        }
    }

    #[inline]
    fn find_insert_key_idx(&self, key: &InsertKey<'_>, key_hash: u64) -> Option<usize> {
        match key {
            InsertKey::BorrowedSource(s) => self.find_source_idx(key_hash, s),
            InsertKey::OwnedSource(s) => self.find_source_idx(key_hash, s),
            InsertKey::Sha256(h) => self.find_sha256_idx(key_hash, h),
        }
    }

    /// Place an entry into `self.slots` knowing its key is not already present
    /// and that `self.slots` has at least one empty bucket.
    #[inline]
    fn place_entry(&mut self, entry: Entry) {
        let mask = self.slots.len() - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut idx = (entry.hash() as usize) & mask;
        while !self.slots[idx].is_empty() {
            idx = (idx + 1) & mask;
        }
        self.slots[idx] = entry;
    }

    /// Repair linear-probing clusters after clearing `hole_idx` to `Entry::Empty`.
    fn repair_after_clear(&mut self, hole_idx: usize) {
        let mask = self.slots.len() - 1;
        let mut j = (hole_idx + 1) & mask;
        while !self.slots[j].is_empty() {
            let entry = mem::replace(&mut self.slots[j], Entry::Empty);
            self.place_entry(entry);
            j = (j + 1) & mask;
        }
    }

    fn remove_at(&mut self, slot_idx: usize) -> Option<Arc<ast::Document>> {
        let old = mem::replace(&mut self.slots[slot_idx], Entry::Empty);
        let weight = old.weight();
        let doc = old.into_doc()?;
        self.len -= 1;
        self.bytes -= weight;
        self.repair_after_clear(slot_idx);
        Some(doc)
    }

    fn ensure_capacity_for_one_more(&mut self) {
        let needed_len = self.len + 1;
        if needed_len * 2 <= self.slots.len() {
            return;
        }
        let max_cap = self
            .max_entries
            .saturating_mul(2)
            .next_power_of_two()
            .max(2);
        let new_cap = if self.slots.is_empty() {
            4usize.min(max_cap)
        } else {
            (self.slots.len() * 2).min(max_cap)
        };
        let mut new_slots = Vec::with_capacity(new_cap);
        new_slots.resize_with(new_cap, || Entry::Empty);
        let old_slots = mem::replace(&mut self.slots, new_slots);
        for entry in old_slots {
            if !entry.is_empty() {
                self.place_entry(entry);
            }
        }
        self.clock_hand = 0;
    }

    fn store_new(
        &mut self,
        key: InsertKey<'_>,
        key_hash: u64,
        doc: Arc<ast::Document>,
        weight: usize,
        freq: u8,
    ) {
        self.ensure_capacity_for_one_more();
        let entry = Entry::from_insert_key(key, key_hash, weight, doc, freq);
        self.place_entry(entry);
        self.len += 1;
        self.bytes += weight;
    }

    fn insert_inner(
        &mut self,
        key: InsertKey<'_>,
        key_hash: u64,
        weight: usize,
        doc: Arc<ast::Document>,
    ) -> InsertOutcome {
        let resident = self
            .find_insert_key_idx(&key, key_hash)
            .map(|idx| (idx, self.slots[idx].weight()));

        let eval_event = if weight > self.max_bytes {
            InsertEvent::ExceedsMaxBytes
        } else if self.max_entries == 0 {
            InsertEvent::ZeroEntryCap
        } else if let Some((_, old_weight)) = resident {
            if self.bytes - old_weight <= self.max_bytes - weight {
                InsertEvent::ResidentFitsInPlace
            } else {
                InsertEvent::ResidentNeedsEviction
            }
        } else if self.len < self.max_entries && self.bytes <= self.max_bytes - weight {
            InsertEvent::AbsentFitsCold
        } else {
            InsertEvent::AbsentNeedsEviction
        };

        let (phase, action) = insert_transition(InsertPhase::Evaluating, eval_event);
        match action {
            InsertAction::RejectTooLarge => return InsertOutcome::RejectedTooLarge,
            InsertAction::RejectByAdmission => return InsertOutcome::RejectedByAdmission,
            InsertAction::UpdateInPlace => {
                let (slot_idx, old_weight) = resident.expect("resident slot exists");
                self.bytes = self.bytes - old_weight + weight;
                self.slots[slot_idx].update_in_place(weight, doc);
                return InsertOutcome::Admitted { evicted: 0 };
            }
            InsertAction::AdmitCold => {
                if let Some(filter) = &mut self.admission {
                    filter.note_admitted(key_hash);
                }
                self.store_new(key, key_hash, doc, weight, 1);
                return InsertOutcome::Admitted { evicted: 0 };
            }
            InsertAction::ConsultFilter => {}
            _ => unreachable!("unexpected action from Evaluating: {action:?}"),
        }

        // Full shard (or resident weight-increasing update needing room):
        // lazily allocate and consult the TinyLFU doorkeeper + Count-Min Sketch
        // while keeping any resident entry intact in `self.slots`.
        let max_entries = self.max_entries;
        let filter = self
            .admission
            .get_or_insert_with(|| Box::new(TinyLfuFilter::new(max_entries)));
        let (cand_freq, aged) = filter.record_candidate(key_hash);
        if aged {
            for slot in &self.slots {
                if !slot.is_empty() {
                    let meta = slot.meta();
                    let m = meta.load(Ordering::Relaxed);
                    let f = ((m & 0x0F) >> 1).max(1);
                    meta.store((m & VISITED_BIT) | f, Ordering::Relaxed);
                }
            }
        }

        // For an already-resident key, preserve its live resident frequency so
        // a hot entry admitted on the cold path is not downgraded to a one-shot
        // when the TinyLFU filter is lazily allocated later.
        let eff_freq = match resident {
            Some((slot_idx, _)) => {
                let res_freq = self.slots[slot_idx].meta().load(Ordering::Relaxed) & 0x0F;
                cand_freq.max(res_freq)
            }
            None => cand_freq,
        };

        // Every resident entry has `freq >= 1`, so an effective frequency `<= 1`
        // can never strictly beat a resident entry. Reject immediately without
        // sweeping, disturbing the CLOCK hand, or removing any resident entry.
        let admit_event = if eff_freq <= 1 {
            InsertEvent::CandidateOneShot
        } else {
            InsertEvent::CandidateEligible
        };
        let (phase, action) = insert_transition(phase, admit_event);
        let evicted = match action {
            InsertAction::RejectByAdmission => return InsertOutcome::RejectedByAdmission,
            InsertAction::SweepAll => self.evict_for_admission(eff_freq, weight, None),
            InsertAction::SweepExcludingResident => {
                self.evict_for_admission(eff_freq, weight, resident)
            }
            _ => unreachable!("unexpected action from admission gate: {action:?}"),
        };

        let sweep_event = if evicted.is_some() {
            InsertEvent::SweepSucceeded
        } else {
            InsertEvent::SweepFailed
        };
        let (_done, action) = insert_transition(phase, sweep_event);
        match action {
            InsertAction::RejectByAdmission => InsertOutcome::RejectedByAdmission,
            InsertAction::StoreNewAfterEvict => {
                let evicted = evicted.expect("sweep succeeded");
                self.store_new(key, key_hash, doc, weight, eff_freq);
                InsertOutcome::Admitted { evicted }
            }
            InsertAction::UpdateResidentAfterEvict => {
                let evicted = evicted.expect("sweep succeeded");
                let (_, old_weight) = resident.expect("resident slot exists");
                // Cluster repair after victim eviction may have relocated the
                // resident entry, so re-locate it before updating in place.
                let new_slot_idx = self
                    .find_insert_key_idx(&key, key_hash)
                    .expect("resident entry was excluded from eviction and must remain findable");
                self.bytes = self.bytes - old_weight + weight;
                self.slots[new_slot_idx].update_in_place_with_freq(weight, doc, eff_freq);
                InsertOutcome::Admitted { evicted }
            }
            _ => unreachable!("unexpected action from sweep outcome: {action:?}"),
        }
    }

    /// Sweep the CLOCK ring (up to 2 full passes: first pass clears `visited`,
    /// second pass collects unvisited victims strictly colder than `cand_freq`)
    /// and evict them if enough slots and bytes can be freed.
    ///
    /// When `resident` is `Some((slot_idx, old_weight))`, `slot_idx` is
    /// excluded from eviction (and its `visited` bit is untouched) so a
    /// weight-increasing update never evicts itself and remains intact if the
    /// sweep cannot free enough room.
    fn evict_for_admission(
        &mut self,
        cand_freq: u8,
        weight: usize,
        resident: Option<(usize, usize)>,
    ) -> Option<usize> {
        let ring_len = self.slots.len();
        if ring_len == 0 || weight > self.max_bytes {
            return None;
        }

        let (excluded_idx, excluded_weight) = match resident {
            Some((idx, w)) => (Some(idx), w),
            None => (None, 0),
        };
        let max_bytes_after_weight = self.max_bytes - weight;
        let has_room = |victim_count: usize, freed_bytes: usize| -> bool {
            let len_ok = if resident.is_some() {
                self.len - victim_count <= self.max_entries
            } else {
                self.len - victim_count < self.max_entries
            };
            len_ok && self.bytes - excluded_weight - freed_bytes <= max_bytes_after_weight
        };

        let mask = ring_len - 1;
        let mut first_victim: Option<usize> = None;
        let mut extra_victims: Vec<usize> = Vec::new();
        let mut victim_count = 0usize;
        let mut freed_bytes = 0usize;
        let max_steps = ring_len * 2;
        for _ in 0..max_steps {
            if has_room(victim_count, freed_bytes) {
                break;
            }
            let idx = self.clock_hand & mask;
            self.clock_hand = (idx + 1) & mask;

            if excluded_idx == Some(idx) {
                continue;
            }
            let slot = &self.slots[idx];
            if slot.is_empty() {
                continue;
            }
            let meta = slot.meta();
            let m = meta.load(Ordering::Relaxed);
            if (m & VISITED_BIT) != 0 {
                meta.store(m & !VISITED_BIT, Ordering::Relaxed);
                continue;
            }
            let victim_freq = m & 0x0F;
            if cand_freq > victim_freq && first_victim != Some(idx) && !extra_victims.contains(&idx)
            {
                freed_bytes += slot.weight();
                victim_count += 1;
                if first_victim.is_none() {
                    first_victim = Some(idx);
                } else {
                    extra_victims.push(idx);
                }
            }
        }

        if !has_room(victim_count, freed_bytes) {
            return None;
        }

        if let Some(first) = first_victim {
            if extra_victims.is_empty() {
                self.remove_at(first);
            } else {
                // Multi-victim eviction: clear all victims first, then repair
                // linear-probing clusters from each hole.
                let w = self.slots[first].weight();
                self.slots[first] = Entry::Empty;
                self.len -= 1;
                self.bytes -= w;
                for &idx in &extra_victims {
                    let w = self.slots[idx].weight();
                    self.slots[idx] = Entry::Empty;
                    self.len -= 1;
                    self.bytes -= w;
                }
                self.repair_after_clear(first);
                for idx in extra_victims {
                    self.repair_after_clear(idx);
                }
            }
        }
        Some(victim_count)
    }
}

/// `TinyLFU` admission filter: a 4-hash doorkeeper Bloom filter fronting a
/// 4-row, 4-bit Count-Min Sketch.
///
/// One-shot keys stop at the doorkeeper (`cand_freq = 1`) and never increment
/// or age the Count-Min Sketch, so a flood of unique junk queries cannot decay
/// hot resident entries. Repeated keys pass the doorkeeper into the sketch;
/// when the sketch reaches its sample budget, it halves all sketch counters and
/// signals the shard to halve resident frequencies so genuinely new working
/// sets can replace idle entries.
struct TinyLfuFilter {
    /// 4-hash Bloom filter (`doorkeeper_bits` bits packed in `u64`s).
    doorkeeper: Vec<u64>,
    doorkeeper_bit_mask: usize,
    doorkeeper_inserts: usize,
    doorkeeper_reset: usize,
    /// 4-row 4-bit Count-Min Sketch packed into one contiguous `Vec<u64>`
    /// (`4 * sketch_row_words` words, 16 counters per `u64`).
    sketch: Vec<u64>,
    sketch_row_words: usize,
    sketch_col_mask: usize,
    sketch_inserts: usize,
    sketch_reset: usize,
}

impl TinyLfuFilter {
    fn new(shard_cap: usize) -> Self {
        let doorkeeper_reset = shard_cap.saturating_mul(8).max(64);
        // 32 bits per expected insert with 4 hashes gives ~0.019% peak FP rate
        // (< 0.002% average), using only 1 KiB per shard at default settings.
        let doorkeeper_bits = doorkeeper_reset
            .saturating_mul(32)
            .max(1024)
            .next_power_of_two();
        let doorkeeper_words = doorkeeper_bits / 64;

        let sketch_width = shard_cap.saturating_mul(4).max(64).next_power_of_two();
        let sketch_row_words = (sketch_width / 16).max(1);
        let sketch_reset = shard_cap.saturating_mul(10).max(64);

        Self {
            doorkeeper: vec![0u64; doorkeeper_words],
            doorkeeper_bit_mask: doorkeeper_bits - 1,
            doorkeeper_inserts: 0,
            doorkeeper_reset,
            sketch: vec![0u64; sketch_row_words * 4],
            sketch_row_words,
            sketch_col_mask: sketch_width - 1,
            sketch_inserts: 0,
            sketch_reset,
        }
    }

    fn clear(&mut self) {
        self.doorkeeper.fill(0);
        self.doorkeeper_inserts = 0;
        self.sketch.fill(0);
        self.sketch_inserts = 0;
    }

    /// Mark a cold-admitted key in the doorkeeper.
    fn note_admitted(&mut self, hash: u64) {
        if !self.doorkeeper_test_and_set(hash) {
            self.doorkeeper_inserts += 1;
            if self.doorkeeper_inserts >= self.doorkeeper_reset {
                self.doorkeeper.fill(0);
                self.doorkeeper_inserts = 0;
            }
        }
    }

    /// Record a candidate access on a full shard. Returns `(estimated_freq,
    /// should_age_residents)`.
    fn record_candidate(&mut self, hash: u64) -> (u8, bool) {
        if !self.doorkeeper_test_and_set(hash) {
            self.doorkeeper_inserts += 1;
            if self.doorkeeper_inserts >= self.doorkeeper_reset {
                self.doorkeeper.fill(0);
                self.doorkeeper_inserts = 0;
            }
            return (1, false);
        }

        let min_sketch = self.sketch_increment(hash);
        self.sketch_inserts += 1;
        let aged = if self.sketch_inserts >= self.sketch_reset {
            for word in &mut self.sketch {
                // Bit-parallel halving of 16 packed 4-bit counters.
                *word = (*word >> 1) & 0x7777_7777_7777_7777;
            }
            self.sketch_inserts = 0;
            true
        } else {
            false
        };
        (min_sketch.saturating_add(1).min(MAX_FREQ), aged)
    }

    fn doorkeeper_test_and_set(&mut self, hash: u64) -> bool {
        const SEEDS: [u64; 4] = [
            0x9E37_79B9_7F4A_7C15,
            0xBF58_476D_1CE4_E5B9,
            0x94D0_49BB_1331_11EB,
            0xD6E8_FEB8_6659_FD93,
        ];
        let mut all_present = true;
        for seed in SEEDS {
            let mixed = mix64(hash ^ seed);
            #[allow(clippy::cast_possible_truncation)]
            let bit = (mixed as usize) & self.doorkeeper_bit_mask;
            let word = bit >> 6;
            let mask = 1u64 << (bit & 63);
            if (self.doorkeeper[word] & mask) == 0 {
                all_present = false;
                self.doorkeeper[word] |= mask;
            }
        }
        all_present
    }

    fn sketch_increment(&mut self, hash: u64) -> u8 {
        const SEEDS: [u64; 4] = [
            0x517C_C1B7_2722_0A95,
            0x2545_F491_4F6C_DD1D,
            0xA076_1D64_78BD_642F,
            0xE703_7ED1_A0B4_28DB,
        ];
        let mut min_val = MAX_FREQ;
        for (row_idx, seed) in SEEDS.iter().enumerate() {
            let mixed = mix64(hash.wrapping_add(*seed));
            #[allow(clippy::cast_possible_truncation)]
            let col = (mixed as usize) & self.sketch_col_mask;
            let word_idx = row_idx * self.sketch_row_words + (col >> 4);
            let shift = (col & 15) * 4;
            let word = &mut self.sketch[word_idx];
            let cur = ((*word >> shift) & 0xF) as u8;
            let next = cur.saturating_add(1).min(MAX_FREQ);
            if next != cur {
                *word = (*word & !(0xFu64 << shift)) | (u64::from(next) << shift);
            }
            if next < min_val {
                min_val = next;
            }
        }
        min_val
    }
}

#[inline]
const fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_hex_accepts_valid_and_rejects_malformed() {
        let valid_lower = "0123456789abcdef".repeat(4);
        let valid_upper = "0123456789ABCDEF".repeat(4);
        let parsed = crate::sha256::decode_hex(&valid_lower).expect("valid lower");
        assert_eq!(crate::sha256::decode_hex(&valid_upper), Some(parsed));
        assert_eq!(parsed[0], 0x01);
        assert_eq!(parsed[7], 0xef);
        assert!(crate::sha256::decode_hex("short").is_none());
        assert!(crate::sha256::decode_hex(&"z".repeat(64)).is_none());
        assert!(crate::sha256::decode_hex(&"0".repeat(65)).is_none());
        assert_eq!(
            DocumentKey::from_sha256_hex(&valid_lower),
            Some(DocumentKey::Sha256(parsed))
        );
    }

    #[test]
    fn choose_shard_count_respects_bounds() {
        assert_eq!(
            choose_shard_count(
                DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES,
                DEFAULT_DOCUMENT_CACHE_MAX_BYTES,
                DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES
            ),
            32
        );
        assert_eq!(choose_shard_count(4, 1024, 256), 1);
        assert_eq!(choose_shard_count(100, 500, 200), 2);
        assert_eq!(choose_shard_count(100, 200, 200), 1);
    }

    #[test]
    fn zero_capacity_cache_is_safe_noop() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        for cfg in [
            DocumentCacheConfig::new().max_entries(0),
            DocumentCacheConfig::new().max_bytes(0),
            DocumentCacheConfig::new().max_document_bytes(0),
        ] {
            let cache = DocumentCache::with_config(cfg);
            assert!(!cache.insert("{ a }", Arc::clone(&doc)));
            assert!(cache.get("{ a }").is_none());
            assert!(cache.is_empty());
            assert_eq!(cache.len(), 0);
            assert_eq!(cache.bytes(), 0);
        }
    }

    #[test]
    fn fast_keyed_hasher_covers_all_lengths_and_separates_domains() {
        let h = FastKeyedHasher::new();
        for len in [
            0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 500,
        ] {
            let a = "a".repeat(len);
            let mut b = a.clone();
            if len > 0 {
                // Flip the last character.
                b.pop();
                b.push('b');
                assert_ne!(
                    h.hash_source(&a),
                    h.hash_source(&b),
                    "collision on last-byte flip at len={len}"
                );
                // Flip the first character.
                let mut c = a.clone();
                c.replace_range(0..1, "c");
                assert_ne!(
                    h.hash_source(&a),
                    h.hash_source(&c),
                    "collision on first-byte flip at len={len}"
                );
            }
        }
        // Domain separation between 32-byte source and 32-byte SHA-256 digest.
        let s32 = "0123456789abcdef0123456789abcdef";
        let d32: [u8; 32] = s32.as_bytes().try_into().unwrap();
        assert_ne!(h.hash_source(s32), h.hash_sha256(&d32));
    }

    #[test]
    fn flat_table_preserves_probe_invariants_across_removes_and_multi_victim_evictions() {
        // Single-shard cache with tight byte cap so a larger document evicts
        // multiple smaller entries in one pass.
        let cfg = DocumentCacheConfig::new()
            .max_entries(12)
            .max_bytes(180)
            .max_document_bytes(120);
        let cache = DocumentCache::with_config(cfg);
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // Populate 10 small entries (15 bytes each = 150 bytes).
        let smalls: Vec<String> = (0..10).map(|i| format!("{{ s{i:02}: hello }}")).collect();
        for q in &smalls {
            assert!(cache.insert_source_str(q, Arc::clone(&doc)));
        }
        assert_eq!(cache.len(), 10);

        // Remove every other entry and verify remaining entries stay findable.
        for i in (0..10).step_by(2) {
            assert!(cache.remove(&smalls[i]).is_some());
        }
        for (i, q) in smalls.iter().enumerate() {
            assert_eq!(cache.peek(q).is_some(), i % 2 == 1);
        }

        // Re-fill up to 10 entries, then insert a large document (100 bytes)
        // repeatedly so it passes TinyLFU and triggers multi-victim eviction.
        for i in (0..10).step_by(2) {
            assert!(cache.insert_source_str(&smalls[i], Arc::clone(&doc)));
        }
        assert_eq!(cache.len(), 10);
        let big = format!("{{ {}: hello }}", "z".repeat(88));
        assert!(big.len() <= 120 && big.len() > 80);
        let mut admitted = false;
        for _ in 0..10 {
            if cache.insert_source_str(&big, Arc::clone(&doc)) {
                admitted = true;
                break;
            }
        }
        assert!(
            admitted,
            "large document should evict multiple small victims"
        );
        assert!(cache.peek(&big).is_some());
        assert!(cache.bytes() <= cfg.max_bytes);
        assert!(cache.len() <= cfg.max_entries);

        // Verify linear-probing invariant directly on every live entry in shard 0.
        let guard = cache.shards()[0].read();
        let cap = guard.slots.len();
        assert!(cap.is_power_of_two() && guard.len < cap);
        let mask = cap - 1;
        let mut seen = 0usize;
        for (pos, entry) in guard.slots.iter().enumerate() {
            if !entry.is_empty() {
                seen += 1;
                #[allow(clippy::cast_possible_truncation)]
                let mut cur = (entry.hash() as usize) & mask;
                while cur != pos {
                    assert!(
                        !guard.slots[cur].is_empty(),
                        "broken probe chain: empty slot {cur} before entry at {pos}"
                    );
                    cur = (cur + 1) & mask;
                }
            }
        }
        assert_eq!(seen, guard.len);
    }

    /// Every resident entry is reachable from its home slot, and `len` and
    /// `bytes` match the table. The table-level properties of
    /// `spec/DocumentCacheTable.tla` (`Findable`, `NoDuplicates`,
    /// `LenAccurate`, `BytesAccurate`, `WithinBounds`).
    fn assert_table_consistent(state: &ShardState) {
        let mut len = 0;
        let mut bytes = 0;
        for (idx, slot) in state.slots.iter().enumerate() {
            let Entry::Sha256 { hash, digest, .. } = slot else {
                assert!(slot.is_empty(), "the test only inserts digests");
                continue;
            };
            len += 1;
            bytes += slot.weight();
            assert_eq!(
                state.find_sha256_idx(*hash, digest),
                Some(idx),
                "entry in slot {idx} is not reachable from its home slot"
            );
        }
        assert_eq!(state.len, len);
        assert_eq!(state.bytes, bytes);
        assert!(state.len <= state.max_entries);
        assert!(state.bytes <= state.max_bytes);
    }

    /// Multi-victim CLOCK eviction clears several slots before repairing the
    /// probe clusters behind each hole. Drive it with keys whose hashes
    /// collide on the low bits (three home slots for twelve keys) and mixed
    /// weights, so evictions open several holes inside one cluster.
    #[test]
    fn multi_victim_eviction_keeps_every_resident_findable() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let mut state = ShardState::new(4, 6);
        let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
        let mut multi_victim = 0;
        for _ in 0..20_000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            // Skew towards low ids so some keys turn hot and win admission.
            let k = u8::try_from((rng % 12).min((rng >> 8) % 12)).unwrap();
            let key_hash = u64::from(k % 3) | (u64::from(k) << 40);
            let weight = usize::from(k % 3) + 1;
            let outcome = state.insert_inner(
                InsertKey::Sha256([k; 32]),
                key_hash,
                weight,
                Arc::clone(&doc),
            );
            if let InsertOutcome::Admitted { evicted } = outcome
                && evicted >= 2
            {
                multi_victim += 1;
            }
            assert_table_consistent(&state);
        }
        assert!(
            multi_victim > 0,
            "the workload must exercise multi-victim eviction"
        );
    }

    #[test]
    fn dc1a_rejected_one_shot_weight_increase_preserves_resident_entry() {
        let doc1 = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc2 = Arc::new(ast::parse("{ b }").into_result().unwrap());
        let doc3 = Arc::new(ast::parse("{ c }").into_result().unwrap());

        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(4)
                .max_bytes(30)
                .max_document_bytes(30),
        );
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];

        assert!(cache.insert_by_sha256(k1, 10, Arc::clone(&doc1)));
        assert!(cache.insert_by_sha256(k2, 20, Arc::clone(&doc2)));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.bytes(), 30);

        // One-shot weight-increasing update on resident `k1`: cannot evict `k2`.
        assert!(!cache.insert_by_sha256(k1, 20, Arc::clone(&doc3)));

        let kept = cache
            .peek_by_sha256(&k1)
            .expect("rejected weight-increasing update must not delete resident k1");
        assert!(Arc::ptr_eq(&kept, &doc1));
        assert!(cache.peek_by_sha256(&k2).is_some());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.bytes(), 30);
        let stats = cache.stats();
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.rejected_by_admission, 1);
    }

    #[test]
    fn dc1b_rejected_sweep_weight_increase_preserves_hot_resident_entry() {
        let doc1 = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc2 = Arc::new(ast::parse("{ b }").into_result().unwrap());
        let doc3 = Arc::new(ast::parse("{ c }").into_result().unwrap());

        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(4)
                .max_bytes(30)
                .max_document_bytes(30),
        );
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];

        assert!(cache.insert_by_sha256(k1, 10, Arc::clone(&doc1)));
        assert!(cache.insert_by_sha256(k2, 20, Arc::clone(&doc2)));
        // Saturate k2 to MAX_FREQ so k1 cannot evict it even once k1 passes the doorkeeper.
        for _ in 0..16 {
            assert!(cache.get_by_sha256(&k2).is_some());
        }
        // Make k1 warm (freq = 4) but still strictly colder than k2 (freq = 15).
        for _ in 0..3 {
            assert!(cache.get_by_sha256(&k1).is_some());
        }

        // First attempt enters doorkeeper / sweeps; second attempt guarantees
        // cand_freq >= 2 so evict_for_admission sweeps and returns None.
        assert!(!cache.insert_by_sha256(k1, 20, Arc::clone(&doc3)));
        assert!(!cache.insert_by_sha256(k1, 20, Arc::clone(&doc3)));

        let kept = cache
            .peek_by_sha256(&k1)
            .expect("sweep-rejected weight-increasing update must not delete resident k1");
        assert!(Arc::ptr_eq(&kept, &doc1));
        assert!(cache.peek_by_sha256(&k2).is_some());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.bytes(), 30);
        let stats = cache.stats();
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.rejected_by_admission, 2);
    }

    #[test]
    fn dc2_disabled_cache_separates_too_large_from_admission_rejection() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // Case A: max_entries == 0, non-zero byte limits.
        let zero_entries = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(0)
                .max_bytes(100)
                .max_document_bytes(50),
        );
        assert!(!zero_entries.insert("{ a }", Arc::clone(&doc)));
        assert!(!zero_entries.insert_source_str("{ a }", Arc::clone(&doc)));
        assert!(!zero_entries.insert_by_sha256([1; 32], 50, Arc::clone(&doc)));
        assert!(!zero_entries.insert_by_sha256([2; 32], 51, Arc::clone(&doc)));
        assert!(!zero_entries.insert("a".repeat(60), Arc::clone(&doc)));
        let stats = zero_entries.stats();
        assert_eq!(stats.rejected_by_admission, 3);
        assert_eq!(stats.rejected_too_large, 2);

        // Case B: max_bytes == 0.
        let zero_bytes = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(10)
                .max_bytes(0)
                .max_document_bytes(50),
        );
        assert!(!zero_bytes.insert("{ a }", Arc::clone(&doc)));
        assert!(!zero_bytes.insert_by_sha256([1; 32], 0, Arc::clone(&doc)));
        let stats = zero_bytes.stats();
        assert_eq!(stats.rejected_too_large, 1);
        assert_eq!(stats.rejected_by_admission, 1);

        // Case C: max_document_bytes == 0.
        let zero_doc_bytes = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(10)
                .max_bytes(100)
                .max_document_bytes(0),
        );
        assert!(!zero_doc_bytes.insert("{ a }", Arc::clone(&doc)));
        assert!(!zero_doc_bytes.insert_by_sha256([1; 32], 0, Arc::clone(&doc)));
        let stats = zero_doc_bytes.stats();
        assert_eq!(stats.rejected_too_large, 1);
        assert_eq!(stats.rejected_by_admission, 1);
    }

    #[test]
    fn cache_insert_gate_agrees_with_spec_on_every_pair() {
        let modes = [CacheMode::Disabled, CacheMode::Enabled];
        let fits = [WeightFit::WithinLimit, WeightFit::ExceedsLimit];

        let mut checked = 0usize;
        for mode in modes {
            for fit in fits {
                checked += 1;
                let expected = match (mode, fit) {
                    (CacheMode::Disabled, WeightFit::WithinLimit) => {
                        CacheGateAction::RejectByAdmission
                    }
                    (CacheMode::Disabled | CacheMode::Enabled, WeightFit::ExceedsLimit) => {
                        CacheGateAction::RejectTooLarge
                    }
                    (CacheMode::Enabled, WeightFit::WithinLimit) => CacheGateAction::ProceedToShard,
                };
                assert_eq!(
                    cache_insert_gate(mode, fit),
                    expected,
                    "mismatch for ({mode:?}, {fit:?})"
                );
            }
        }
        assert_eq!(checked, 4);
    }

    #[test]
    #[expect(clippy::match_same_arms)] // one row per row of the spec's table
    fn insert_transition_agrees_with_spec_on_every_pair() {
        let phases = [
            InsertPhase::Evaluating,
            InsertPhase::CheckingAdmissionAbsent,
            InsertPhase::CheckingAdmissionResident,
            InsertPhase::SweepingAbsent,
            InsertPhase::SweepingResident,
            InsertPhase::Done,
        ];
        let events = [
            InsertEvent::ExceedsMaxBytes,
            InsertEvent::ZeroEntryCap,
            InsertEvent::ResidentFitsInPlace,
            InsertEvent::AbsentFitsCold,
            InsertEvent::ResidentNeedsEviction,
            InsertEvent::AbsentNeedsEviction,
            InsertEvent::CandidateOneShot,
            InsertEvent::CandidateEligible,
            InsertEvent::SweepFailed,
            InsertEvent::SweepSucceeded,
        ];

        let mut checked = 0usize;
        for phase in phases {
            for event in events {
                checked += 1;
                let expected = match (phase, event) {
                    (InsertPhase::Evaluating, InsertEvent::ExceedsMaxBytes) => {
                        (InsertPhase::Done, InsertAction::RejectTooLarge)
                    }
                    (InsertPhase::Evaluating, InsertEvent::ZeroEntryCap) => {
                        (InsertPhase::Done, InsertAction::RejectByAdmission)
                    }
                    (InsertPhase::Evaluating, InsertEvent::ResidentFitsInPlace) => {
                        (InsertPhase::Done, InsertAction::UpdateInPlace)
                    }
                    (InsertPhase::Evaluating, InsertEvent::AbsentFitsCold) => {
                        (InsertPhase::Done, InsertAction::AdmitCold)
                    }
                    (InsertPhase::Evaluating, InsertEvent::AbsentNeedsEviction) => (
                        InsertPhase::CheckingAdmissionAbsent,
                        InsertAction::ConsultFilter,
                    ),
                    (InsertPhase::Evaluating, InsertEvent::ResidentNeedsEviction) => (
                        InsertPhase::CheckingAdmissionResident,
                        InsertAction::ConsultFilter,
                    ),
                    (InsertPhase::CheckingAdmissionAbsent, InsertEvent::CandidateOneShot) => {
                        (InsertPhase::Done, InsertAction::RejectByAdmission)
                    }
                    (InsertPhase::CheckingAdmissionAbsent, InsertEvent::CandidateEligible) => {
                        (InsertPhase::SweepingAbsent, InsertAction::SweepAll)
                    }
                    (InsertPhase::CheckingAdmissionResident, InsertEvent::CandidateOneShot) => {
                        (InsertPhase::Done, InsertAction::RejectByAdmission)
                    }
                    (InsertPhase::CheckingAdmissionResident, InsertEvent::CandidateEligible) => (
                        InsertPhase::SweepingResident,
                        InsertAction::SweepExcludingResident,
                    ),
                    (InsertPhase::SweepingAbsent, InsertEvent::SweepFailed) => {
                        (InsertPhase::Done, InsertAction::RejectByAdmission)
                    }
                    (InsertPhase::SweepingAbsent, InsertEvent::SweepSucceeded) => {
                        (InsertPhase::Done, InsertAction::StoreNewAfterEvict)
                    }
                    (InsertPhase::SweepingResident, InsertEvent::SweepFailed) => {
                        (InsertPhase::Done, InsertAction::RejectByAdmission)
                    }
                    (InsertPhase::SweepingResident, InsertEvent::SweepSucceeded) => {
                        (InsertPhase::Done, InsertAction::UpdateResidentAfterEvict)
                    }
                    _ => (InsertPhase::Done, InsertAction::Invalid),
                };
                assert_eq!(
                    insert_transition(phase, event),
                    expected,
                    "mismatch for ({phase:?}, {event:?})"
                );
            }
        }
        assert_eq!(checked, 60);
    }

    #[test]
    fn resident_weight_increase_evicts_colder_victims_and_survives_cluster_relocation() {
        let doc1 = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc2 = Arc::new(ast::parse("{ b }").into_result().unwrap());
        let doc3 = Arc::new(ast::parse("{ c }").into_result().unwrap());
        let doc_big = Arc::new(ast::parse("{ big }").into_result().unwrap());

        // Use colliding low-bit hashes (all home = 0) so evicting victims at
        // slots 0 and 1 forces `repair_after_clear` to relocate the resident
        // key from slot 2 down to slot 0!
        let mut state = ShardState::new(3, 3);
        let k0 = [0u8; 32];
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];
        let h0 = 0x0000_0000_0000_0000_u64;
        let h1 = 0x0001_0000_0000_0000_u64;
        let h2 = 0x0002_0000_0000_0000_u64;

        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k0), h0, 1, Arc::clone(&doc1)),
            InsertOutcome::Admitted { evicted: 0 }
        );
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k1), h1, 1, Arc::clone(&doc2)),
            InsertOutcome::Admitted { evicted: 0 }
        );
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k2), h2, 1, Arc::clone(&doc3)),
            InsertOutcome::Admitted { evicted: 0 }
        );
        // k2 sits behind k0 and k1 in the same probe cluster; make k2 hot.
        let k2_slot_before = state.find_sha256_idx(h2, &k2).unwrap();
        assert_eq!(k2_slot_before, 2);
        state.slots[k2_slot_before].record_hit();
        state.slots[k2_slot_before].record_hit();

        // Grow k2 from weight 1 -> weight 3: must evict BOTH k0 and k1, repair
        // both holes (relocating k2 to slot 0), and update k2 in place.
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k2), h2, 3, Arc::clone(&doc_big)),
            InsertOutcome::Admitted { evicted: 2 }
        );
        assert_table_consistent(&state);
        assert_eq!(state.len, 1);
        assert_eq!(state.bytes, 3);
        assert!(state.find_sha256(h0, &k0).is_none());
        assert!(state.find_sha256(h1, &k1).is_none());
        let relocated_idx = state.find_sha256_idx(h2, &k2).expect("k2 still resident");
        assert_eq!(relocated_idx, 0);
        assert!(Arc::ptr_eq(state.slots[relocated_idx].doc(), &doc_big));
        assert_eq!(state.slots[relocated_idx].weight(), 3);
    }

    #[test]
    fn shard_insert_inner_rejects_oversized_and_zero_cap_without_mutating_residents() {
        let doc1 = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc2 = Arc::new(ast::parse("{ b }").into_result().unwrap());

        let mut state = ShardState::new(2, 10);
        let k1 = [1u8; 32];
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k1), 7, 5, Arc::clone(&doc1)),
            InsertOutcome::Admitted { evicted: 0 }
        );
        // Oversized weight (even usize::MAX) on a resident key must not overflow
        // or delete k1.
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k1), 7, 11, Arc::clone(&doc2)),
            InsertOutcome::RejectedTooLarge
        );
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k1), 7, usize::MAX, Arc::clone(&doc2)),
            InsertOutcome::RejectedTooLarge
        );
        assert_table_consistent(&state);
        assert_eq!(state.len, 1);
        assert_eq!(state.bytes, 5);
        assert!(Arc::ptr_eq(state.find_sha256(7, &k1).unwrap().doc(), &doc1));

        // Zero-entry shard classifies within-byte-limit inserts as RejectedByAdmission
        // and over-byte-limit inserts as RejectedTooLarge.
        let mut zero_cap = ShardState::new(0, 10);
        assert_eq!(
            zero_cap.insert_inner(InsertKey::Sha256(k1), 7, 5, Arc::clone(&doc1)),
            InsertOutcome::RejectedByAdmission
        );
        assert_eq!(
            zero_cap.insert_inner(InsertKey::Sha256(k1), 7, 11, Arc::clone(&doc1)),
            InsertOutcome::RejectedTooLarge
        );
    }

    #[test]
    fn colliding_weight_varying_updates_never_lose_residents_on_rejection() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let mut state = ShardState::new(4, 6);
        let mut rng = 0xD6E8_FEB8_6659_FD93_u64;
        let mut rejected_res_updates = 0usize;
        let mut admitted_res_evict_updates = 0usize;

        for _ in 0..20_000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let k = u8::try_from(rng % 8).unwrap();
            let digest = [k; 32];
            let key_hash = u64::from(k % 3) | (u64::from(k) << 40);
            // Vary weight independently of key so resident entries frequently
            // attempt weight-increasing updates.
            let weight = usize::try_from((rng >> 16) % 4).unwrap() + 1;
            let was_resident = state.find_sha256_idx(key_hash, &digest);
            let old_len = state.len;
            let old_bytes = state.bytes;
            let old_weight = was_resident.map(|idx| state.slots[idx].weight());

            let outcome = state.insert_inner(
                InsertKey::Sha256(digest),
                key_hash,
                weight,
                Arc::clone(&doc),
            );
            match outcome {
                InsertOutcome::RejectedByAdmission | InsertOutcome::RejectedTooLarge => {
                    assert_eq!(state.len, old_len, "rejection must not drop entries");
                    assert_eq!(state.bytes, old_bytes, "rejection must not alter bytes");
                    if let Some(ow) = old_weight {
                        rejected_res_updates += 1;
                        let still = state
                            .find_sha256(key_hash, &digest)
                            .expect("rejected update must preserve resident entry");
                        assert_eq!(still.weight(), ow);
                    }
                }
                InsertOutcome::Admitted { evicted } => {
                    if was_resident.is_some() && evicted > 0 {
                        admitted_res_evict_updates += 1;
                    }
                }
            }
            assert_table_consistent(&state);
        }
        assert!(
            rejected_res_updates > 0,
            "workload must exercise rejected resident weight-increasing updates"
        );
        assert!(
            admitted_res_evict_updates > 0,
            "workload must exercise evicting resident weight-increasing updates"
        );
    }
}
