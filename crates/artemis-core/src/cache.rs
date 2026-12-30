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
//! returning [`ParseResult::Validated`] and `wrap_validate` caching on miss)
//! with zero external dependencies and no `unsafe`.
//!
//! # Concurrency and eviction
//!
//! Entries are partitioned across power-of-two shards (up to 32) behind
//! cache-line-aligned per-shard [`RwLock`]s with thread-striped atomic
//! hit/miss counters and per-shard atomic occupancy mirrors. Cache hits take
//! only a shared read lock and check a single packed atomic metadata byte
//! (avoiding cache-line writes once hot), so concurrent hits avoid counter and
//! cross-shard false sharing. [`DocumentCache::stats`], [`DocumentCache::len`],
//! and [`DocumentCache::bytes`] read only relaxed atomics without acquiring
//! any shard locks, and an optional [`DocumentCacheObserver`] receives cache
//! lifecycle callbacks strictly outside all shard locks.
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
use std::ops::{Deref, DerefMut};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use artemis_parser as ast;

use crate::instrumentation::{
    DocumentCacheEvent, Instrumentation, InstrumentationPhases, NextParse, NextValidate,
    ParseContext, ParseResult, ValidateContext, ValidateResult, ValidationCacheability,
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

/// Largest power of two representable in `usize`.
const MAX_POWER_OF_TWO_USIZE: usize = 1usize << (usize::BITS - 1);

/// Upper bound on the byte-estimated per-shard capacity used when sizing
/// [`TinyLfuFilter`] for a byte-limited shard whose resident count (`len`) is
/// still small (e.g. `max_entries(usize::MAX)` with large documents).
///
/// Keeps filter memory at <= 160 KiB per shard (<= 5 MiB across [`MAX_SHARDS`]
/// saturated shards) when a shard fills with <= 4,096 entries, while still
/// allowing shards that genuinely hold more entries (`len > 4_096`) to scale
/// their filter to their actual working set up to [`MAX_FILTER_SHARD_CAP`].
const MAX_BYTE_ESTIMATED_FILTER_CAP: usize = 4_096;

/// Hard upper bound on the per-shard capacity used to size [`TinyLfuFilter`].
///
/// Covers caches holding up to `4,194,304` entries across [`MAX_SHARDS`]
/// shards (`131,072` per shard) without regressing admission accuracy on large
/// working sets, while bounding per-shard filter memory to at most 5 MiB
/// (4 MiB doorkeeper + 1 MiB Count-Min Sketch) and preventing
/// `next_power_of_two()` overflow or OOM on extreme `max_entries` / `max_bytes`
/// settings.
const MAX_FILTER_SHARD_CAP: usize = 131_072;

/// Maximum doorkeeper Bloom filter width in bits (`33_554_432` bits = 4 MiB).
const MAX_DOORKEEPER_BITS: usize = match (MAX_FILTER_SHARD_CAP * 8 * 32).checked_next_power_of_two()
{
    Some(bits) => bits,
    None => panic!("MAX_FILTER_SHARD_CAP overflows doorkeeper_bits"),
};

/// Maximum Count-Min Sketch row width in 4-bit counters (`524_288` = 1 MiB across 4 rows).
const MAX_SKETCH_WIDTH: usize = match (MAX_FILTER_SHARD_CAP * 4).checked_next_power_of_two() {
    Some(width) => width,
    None => panic!("MAX_FILTER_SHARD_CAP overflows sketch_width"),
};

const _: () = {
    assert!(MAX_DOORKEEPER_BITS >= 1024);
    assert!(MAX_DOORKEEPER_BITS.is_power_of_two());
    assert!(MAX_DOORKEEPER_BITS.is_multiple_of(64));
    assert!(MAX_SKETCH_WIDTH >= 64);
    assert!(MAX_SKETCH_WIDTH.is_power_of_two());
    assert!(MAX_SKETCH_WIDTH.is_multiple_of(16));
};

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

/// Optional observer hook for [`DocumentCache`] lifecycle events.
///
/// Implement this trait to export live cache metrics (e.g., `metrics`,
/// Prometheus, `DogStatsD`, or OpenTelemetry) without polling
/// [`DocumentCache::stats`] on every request. Attach an observer via
/// [`DocumentCache::with_observer`] or
/// [`DocumentCache::with_config_and_observer`].
///
/// # Lock discipline and ordering
///
/// Every callback is invoked strictly **outside** all internal shard
/// [`RwLock`] guards and after the corresponding cache counters and occupancy
/// have been updated, so observers may safely call [`DocumentCache::stats`],
/// [`DocumentCache::len`], [`DocumentCache::bytes`], [`DocumentCache::peek`],
/// or even mutate the cache ([`DocumentCache::insert`],
/// [`DocumentCache::remove`], [`DocumentCache::clear`]) without deadlocking.
///
/// - When an insertion evicts residents, [`Self::on_evict`] fires immediately
///   before the [`Self::on_insert`] for that same insertion. If
///   [`Self::on_evict`] panics, [`Self::on_insert`] is still invoked during
///   unwinding (with any secondary panic caught so it cannot trigger a
///   double-panic abort) so observer insertion metrics stay aligned with the
///   already committed cache entry, and the original [`Self::on_evict`] panic
///   propagates to the caller.
/// - Explicit removals ([`DocumentCache::remove`],
///   [`DocumentCache::remove_by_sha256`]) and [`DocumentCache::clear`] do not
///   invoke any callback (and are not counted as evictions); read
///   [`DocumentCache::len`] / [`DocumentCache::bytes`] for live occupancy.
/// - Callbacks run synchronously on the calling thread and may run
///   concurrently from many threads; their order across threads is not
///   linearized with [`DocumentCache::stats`] snapshots.
/// - Because no lock is held, a panicking callback propagates to the caller
///   without poisoning any shard, and the cache's own state and counters
///   already reflect the completed operation.
///
/// All methods default to no-ops; implement only the events you need.
pub trait DocumentCacheObserver: Send + Sync + 'static {
    /// Called after a cache lookup hits (`get`, `get_by_sha256`, `get_by_key`,
    /// or `Instrumentation::wrap_parse`). Not called for `peek` lookups.
    fn on_hit(&self) {}

    /// Called after a cache lookup misses (`get`, `get_by_sha256`, `get_by_key`,
    /// or `Instrumentation::wrap_parse`). Not called for `peek` lookups.
    fn on_miss(&self) {}

    /// Called after a document of `doc_bytes` source bytes is admitted into the
    /// cache (including in-place updates).
    fn on_insert(&self, _doc_bytes: usize) {}

    /// Called after one or more resident entries are evicted to make room for
    /// an incoming insertion, reporting the number of evicted entries and their
    /// combined tracked source bytes.
    fn on_evict(&self, _evicted_count: usize, _evicted_bytes: usize) {}

    /// Called when an insertion of `doc_bytes` source bytes is skipped because
    /// it exceeds `max_document_bytes` or the shard's `max_bytes`.
    fn on_reject_too_large(&self, _doc_bytes: usize) {}

    /// Called when an insertion of `doc_bytes` source bytes is declined by the
    /// admission filter (or by a zero-capacity cache when the document fits the
    /// configured byte limits).
    fn on_reject_admission(&self, _doc_bytes: usize) {}
}

impl<T: DocumentCacheObserver + ?Sized> DocumentCacheObserver for Arc<T> {
    #[inline]
    fn on_hit(&self) {
        (**self).on_hit();
    }

    #[inline]
    fn on_miss(&self) {
        (**self).on_miss();
    }

    #[inline]
    fn on_insert(&self, doc_bytes: usize) {
        (**self).on_insert(doc_bytes);
    }

    #[inline]
    fn on_evict(&self, evicted_count: usize, evicted_bytes: usize) {
        (**self).on_evict(evicted_count, evicted_bytes);
    }

    #[inline]
    fn on_reject_too_large(&self, doc_bytes: usize) {
        (**self).on_reject_too_large(doc_bytes);
    }

    #[inline]
    fn on_reject_admission(&self, doc_bytes: usize) {
        (**self).on_reject_admission(doc_bytes);
    }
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
#[deny(clippy::wildcard_enum_match_arm)]
const fn cache_insert_gate(mode: CacheMode, fit: WeightFit) -> CacheGateAction {
    match mode {
        CacheMode::Disabled => match fit {
            WeightFit::ExceedsLimit => CacheGateAction::RejectTooLarge,
            WeightFit::WithinLimit => CacheGateAction::RejectByAdmission,
        },
        CacheMode::Enabled => match fit {
            WeightFit::ExceedsLimit => CacheGateAction::RejectTooLarge,
            WeightFit::WithinLimit => CacheGateAction::ProceedToShard,
        },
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
    observer: Option<SharedObserver>,
}

/// Attached [`DocumentCacheObserver`] handle.
///
/// `dyn DocumentCacheObserver` is not [`RefUnwindSafe`], which would otherwise
/// strip [`UnwindSafe`] / [`RefUnwindSafe`] from [`DocumentCache`] itself.
/// Asserting unwind safety here is sound for the cache: callbacks only ever run
/// after the cache's own state and counters are fully updated and outside every
/// shard lock, so an observer panic can never expose a torn cache state, and
/// the cache never hands the observer back out.
struct SharedObserver(Arc<dyn DocumentCacheObserver>);

impl UnwindSafe for SharedObserver {}
impl RefUnwindSafe for SharedObserver {}

impl Deref for SharedObserver {
    type Target = dyn DocumentCacheObserver;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &*self.0
    }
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
            .field("observed", &self.observer.is_some())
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
                observer: None,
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
            observer: None,
        }
    }

    /// Attach a [`DocumentCacheObserver`] to receive cache lifecycle events,
    /// replacing any previously attached observer.
    ///
    /// Callbacks are invoked outside all internal shard locks so observers can
    /// safely call [`Self::stats`], [`Self::len`], or [`Self::bytes`] without
    /// deadlocking. The observer is moved into a new [`Arc`]; to attach an
    /// already shared `Arc<dyn DocumentCacheObserver>` without an extra layer
    /// of indirection, use [`Self::with_shared_observer`].
    pub fn with_observer(self, observer: impl DocumentCacheObserver) -> Self {
        self.with_shared_observer(Arc::new(observer))
    }

    /// Attach an already shared [`DocumentCacheObserver`], replacing any
    /// previously attached observer.
    ///
    /// Unlike [`Self::with_observer`], this stores `observer` as is, so each
    /// callback costs a single dynamic dispatch.
    pub fn with_shared_observer(mut self, observer: Arc<dyn DocumentCacheObserver>) -> Self {
        self.observer = Some(SharedObserver(observer));
        self
    }

    /// Create a cache with a custom [`DocumentCacheConfig`] and an attached
    /// [`DocumentCacheObserver`].
    pub fn with_config_and_observer(
        config: DocumentCacheConfig,
        observer: impl DocumentCacheObserver,
    ) -> Self {
        Self::with_config(config).with_observer(observer)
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
        let outcome = shard.insert_and_publish(
            InsertKey::BorrowedSource(source),
            key_hash,
            weight,
            document,
        );
        self.notify_insert(weight, outcome)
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
        let outcome = shard.insert_and_publish(insert_key, key_hash, weight_bytes, document);
        self.notify_insert(weight_bytes, outcome)
    }

    /// Remove the entry keyed by `source`, returning its document if present.
    pub fn remove(&self, source: &str) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        let hash = self.hasher.hash_source(source);
        let shard = shard_for(shards, *shard_mask, hash);
        shard.write_with(|state| {
            let slot_idx = state.find_source_idx(hash, source)?;
            state.remove_at(slot_idx)
        })
    }

    /// Remove the entry keyed by a SHA-256 digest, returning its document if
    /// present.
    pub fn remove_by_sha256(&self, digest: &[u8; 32]) -> Option<Arc<ast::Document>> {
        let CacheStorage::Enabled { shard_mask, shards } = &self.storage else {
            return None;
        };
        let key_hash = self.hasher.hash_sha256(digest);
        let shard = shard_for(shards, *shard_mask, key_hash);
        shard.write_with(|state| {
            let slot_idx = state.find_sha256_idx(key_hash, digest)?;
            state.remove_at(slot_idx)
        })
    }

    /// Remove all cached entries across all shards (cumulative hit/miss
    /// counters are preserved).
    pub fn clear(&self) {
        for shard in self.shards() {
            shard.write_with(ShardState::clear);
        }
    }

    /// Current number of cached documents across all shards.
    ///
    /// Lock-free: sums per-shard atomic occupancy mirrors with
    /// [`Ordering::Relaxed`] without acquiring any shard locks.
    pub fn len(&self) -> usize {
        self.shards()
            .iter()
            .map(|s| s.len.load(Ordering::Relaxed))
            .sum()
    }

    /// `true` if no documents are currently cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current total tracked source bytes across all cached documents.
    ///
    /// Lock-free: sums per-shard atomic occupancy mirrors with
    /// [`Ordering::Relaxed`] without acquiring any shard locks.
    pub fn bytes(&self) -> usize {
        self.shards()
            .iter()
            .map(|s| s.bytes.load(Ordering::Relaxed))
            .sum()
    }

    /// Snapshot of current occupancy and cumulative counters across all shards.
    ///
    /// Lock-free: reads only per-stripe and per-shard atomics with zero shard
    /// [`RwLock`] acquisitions. Each shard publishes insert/eviction counters
    /// before occupancy mirrors inside its write lock with release/acquire
    /// ordering, so observing post-insert or post-eviction occupancy on a shard
    /// always observes the corresponding counter increments. Counters may
    /// therefore run ahead of occupancy while writers are active, so
    /// `entries + evictions <= insertions` is only guaranteed once quiescent
    /// (as is exact agreement across shards).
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
                    // Load in reverse publication order (`len` -> `bytes` ->
                    // `evictions` with `Acquire`, then `insertions`) to pair
                    // with `ShardWriteGuard::commit_insert` + `sync_occupancy`.
                    out.entries += shard.len.load(Ordering::Acquire);
                    out.bytes += shard.bytes.load(Ordering::Acquire);
                    out.evictions += shard.evictions.load(Ordering::Acquire);
                    out.insertions += shard.insertions.load(Ordering::Relaxed);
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
    #[deny(clippy::wildcard_enum_match_arm)]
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
                        if let Some(obs) = &self.observer {
                            obs.on_reject_too_large(weight);
                        }
                    }
                    CacheGateAction::RejectByAdmission => {
                        rejected_by_admission.fetch_add(1, Ordering::Relaxed);
                        if let Some(obs) = &self.observer {
                            obs.on_reject_admission(weight);
                        }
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
                        if let Some(obs) = &self.observer {
                            obs.on_reject_too_large(weight);
                        }
                        None
                    }
                    CacheGateAction::RejectByAdmission => {
                        unreachable!("enabled cache gate never rejects by admission")
                    }
                }
            }
        }
    }

    /// Notify the optional observer for a committed shard insert outcome
    /// strictly outside all shard locks.
    ///
    /// Shard counters and occupancy mirrors were already published inside
    /// [`ShardWriteGuard::commit_insert`] before the write lock was released.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn notify_insert(&self, doc_bytes: usize, outcome: InsertOutcome) -> bool {
        match outcome {
            InsertOutcome::Admitted {
                evicted_count,
                evicted_bytes,
            } => {
                if let Some(obs) = &self.observer {
                    if evicted_count > 0 {
                        let guard = InsertNotifyGuard::new(&**obs, doc_bytes);
                        obs.on_evict(evicted_count, evicted_bytes);
                        guard.complete_evict();
                    } else {
                        obs.on_insert(doc_bytes);
                    }
                }
                true
            }
            InsertOutcome::RejectedTooLarge => {
                if let Some(obs) = &self.observer {
                    obs.on_reject_too_large(doc_bytes);
                }
                false
            }
            InsertOutcome::RejectedByAdmission => {
                if let Some(obs) = &self.observer {
                    obs.on_reject_admission(doc_bytes);
                }
                false
            }
        }
    }

    #[inline]
    fn record_hit(&self) {
        self.counters[current_stripe_idx()]
            .hits
            .fetch_add(1, Ordering::Relaxed);
        if let Some(obs) = &self.observer {
            obs.on_hit();
        }
    }

    #[inline]
    fn record_miss(&self) {
        self.counters[current_stripe_idx()]
            .misses
            .fetch_add(1, Ordering::Relaxed);
        if let Some(obs) = &self.observer {
            obs.on_miss();
        }
    }
}

/// Explicit phase of the two-step observer notification sequence
/// (`on_evict` -> `on_insert`) for an evicting admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotifyPhase {
    PendingEvict,
    PendingInsert,
    UnwindingInsert,
    Done,
}

/// Events driving [`notify_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotifyEvent {
    EvictCompleted,
    EvictPanicked,
    InsertCompleted,
    InsertPanicked,
}

/// Action returned by [`notify_transition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotifyAction {
    CallInsert,
    CallInsertCatchingPanic,
    FinishOk,
    PropagatePanic,
    ResumeEvictPanic,
    Invalid,
}

/// Pure transition table for [`InsertNotifyGuard`].
///
/// Matches `NotifyTransition(p, ev)` in `spec/DocumentCacheTable.tla` row for
/// row across all 16 `(NotifyPhase, NotifyEvent)` pairs.
#[deny(clippy::wildcard_enum_match_arm)]
const fn notify_transition(phase: NotifyPhase, event: NotifyEvent) -> (NotifyPhase, NotifyAction) {
    use NotifyAction as A;
    use NotifyEvent as E;
    use NotifyPhase as P;
    match phase {
        P::PendingEvict => match event {
            E::EvictCompleted => (P::PendingInsert, A::CallInsert),
            E::EvictPanicked => (P::UnwindingInsert, A::CallInsertCatchingPanic),
            E::InsertCompleted | E::InsertPanicked => (P::Done, A::Invalid),
        },
        P::PendingInsert => match event {
            E::InsertCompleted => (P::Done, A::FinishOk),
            E::InsertPanicked => (P::Done, A::PropagatePanic),
            E::EvictCompleted | E::EvictPanicked => (P::Done, A::Invalid),
        },
        P::UnwindingInsert => match event {
            E::InsertCompleted | E::InsertPanicked => (P::Done, A::ResumeEvictPanic),
            E::EvictCompleted | E::EvictPanicked => (P::Done, A::Invalid),
        },
        P::Done => match event {
            E::EvictCompleted | E::EvictPanicked | E::InsertCompleted | E::InsertPanicked => {
                (P::Done, A::Invalid)
            }
        },
    }
}

/// RAII guard pairing `obs.on_evict(...)` with `obs.on_insert(doc_bytes)`
/// strictly outside all shard locks.
///
/// A live guard always means `on_evict` is still pending: it is consumed either
/// by [`Self::complete_evict`] (which skips [`Drop`]) or by [`Drop`] itself, so
/// double-notification is structurally impossible.
///
/// - Normal path: `on_evict` returns -> [`Self::complete_evict`] calls
///   `obs.on_insert(doc_bytes)` directly with zero `catch_unwind` overhead.
/// - Unwind path: if `on_evict` panics, [`Drop`] calls
///   `obs.on_insert(doc_bytes)` inside [`std::panic::catch_unwind`] so observer
///   insertion metrics stay aligned with the committed cache entry without
///   risking a double-panic process abort if `on_insert` also panics.
///
/// Both paths are statically known, so each is checked against
/// [`notify_transition`] at compile time: changing a row the guard relies on
/// fails the build.
struct InsertNotifyGuard<'a> {
    obs: &'a dyn DocumentCacheObserver,
    doc_bytes: usize,
}

impl<'a> InsertNotifyGuard<'a> {
    #[inline]
    fn new(obs: &'a dyn DocumentCacheObserver, doc_bytes: usize) -> Self {
        Self { obs, doc_bytes }
    }

    #[inline]
    fn complete_evict(self) {
        const {
            use NotifyEvent as E;
            use NotifyPhase as P;
            let (phase, action) = notify_transition(P::PendingEvict, E::EvictCompleted);
            assert!(matches!(action, NotifyAction::CallInsert));
            let (done, action) = notify_transition(phase, E::InsertCompleted);
            assert!(matches!((done, action), (P::Done, NotifyAction::FinishOk)));
            let (done, action) = notify_transition(phase, E::InsertPanicked);
            assert!(matches!(
                (done, action),
                (P::Done, NotifyAction::PropagatePanic)
            ));
        }
        let Self { obs, doc_bytes } = *mem::ManuallyDrop::new(self);
        obs.on_insert(doc_bytes);
    }
}

impl Drop for InsertNotifyGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        const {
            use NotifyEvent as E;
            use NotifyPhase as P;
            let (phase, action) = notify_transition(P::PendingEvict, E::EvictPanicked);
            assert!(matches!(action, NotifyAction::CallInsertCatchingPanic));
            let (done, action) = notify_transition(phase, E::InsertCompleted);
            assert!(matches!(
                (done, action),
                (P::Done, NotifyAction::ResumeEvictPanic)
            ));
            let (done, action) = notify_transition(phase, E::InsertPanicked);
            assert!(matches!(
                (done, action),
                (P::Done, NotifyAction::ResumeEvictPanic)
            ));
        }
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.obs.on_insert(self.doc_bytes);
        })) {
            // Leak the payload: its own `Drop` may panic, which would abort
            // the process while `on_evict` is still unwinding.
            mem::forget(payload);
        }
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
        if !ctx.source.is_empty() {
            if let Some(doc) = self.get(ctx.source) {
                next.record_document_cache(DocumentCacheEvent::Hit);
                return ParseResult::Validated(doc);
            }
            next.record_document_cache(DocumentCacheEvent::Miss);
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
    /// Lock-free mirror of `ShardState::len`, updated exclusively while holding
    /// the shard write lock by [`ShardWriteGuard`]'s `Drop`.
    len: AtomicUsize,
    /// Lock-free mirror of `ShardState::bytes`, updated exclusively while
    /// holding the shard write lock by [`ShardWriteGuard`]'s `Drop`.
    bytes: AtomicUsize,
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
            len: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            insertions: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            rejected_too_large: AtomicU64::new(0),
            rejected_by_admission: AtomicU64::new(0),
        }
    }

    #[inline]
    fn read(&self) -> RwLockReadGuard<'_, ShardState> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Acquire the shard write lock (recovering from poisoning).
    ///
    /// The returned [`ShardWriteGuard`] is the only way to obtain `&mut
    /// ShardState`, and it re-mirrors `len` / `bytes` into the lock-free
    /// atomics when dropped, so the mirrors can never drift from the table.
    #[inline]
    fn write(&self) -> ShardWriteGuard<'_> {
        ShardWriteGuard {
            shard: self,
            guard: self.inner.write().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// Execute a write-lock mutation on this shard, mirroring `state.len` and
    /// `state.bytes` into the shard's lock-free atomics before the write lock
    /// is released (even if `f` panics).
    #[inline]
    fn write_with<R>(&self, f: impl FnOnce(&mut ShardState) -> R) -> R {
        let mut guard = self.write();
        f(&mut guard)
    }

    /// Execute `ShardState::insert_inner` under the shard write lock and
    /// publish outcome counters (`insertions` / `evictions` / `rejected_*`)
    /// BEFORE `ShardWriteGuard::drop` publishes occupancy (`bytes` / `len`)
    /// and releases the write lock.
    #[inline]
    fn insert_and_publish(
        &self,
        key: InsertKey<'_>,
        key_hash: u64,
        weight: usize,
        doc: Arc<ast::Document>,
    ) -> InsertOutcome {
        let mut guard = self.write();
        let outcome = guard.insert_inner(key, key_hash, weight, doc);
        guard.commit_insert(outcome)
    }

    /// Mirror `state.bytes` / `state.len` into the lock-free atomics with
    /// `Ordering::Release`, skipping stores when unchanged to avoid dirtying
    /// the shard cache line.
    ///
    /// Called strictly inside [`ShardWriteGuard::drop`] AFTER any counter
    /// updates in [`ShardWriteGuard::commit_insert`] and BEFORE the write lock
    /// is released. Paired with `Acquire` loads (`len` -> `bytes` ->
    /// `evictions`, then `insertions`) in [`DocumentCache::stats`].
    #[inline]
    fn sync_occupancy(&self, state: &ShardState) {
        if self.bytes.load(Ordering::Relaxed) != state.bytes {
            self.bytes.store(state.bytes, Ordering::Release);
        }
        if self.len.load(Ordering::Relaxed) != state.len {
            self.len.store(state.len, Ordering::Release);
        }
    }
}

/// Exclusive shard write guard that mirrors `ShardState::{len, bytes}` into the
/// shard's lock-free atomics on drop, *before* the inner [`RwLockWriteGuard`]
/// releases the lock.
///
/// Because the sync runs in [`Drop`], it also runs while unwinding from a
/// panicking mutation, so lock-free [`DocumentCache::stats`] /
/// [`DocumentCache::len`] / [`DocumentCache::bytes`] always equal the exact
/// table occupancy whenever no writer holds the shard lock, including after
/// poison recovery.
struct ShardWriteGuard<'a> {
    shard: &'a CacheShard,
    guard: RwLockWriteGuard<'a, ShardState>,
}

impl ShardWriteGuard<'_> {
    /// Publish insert/eviction/rejection counters for `outcome` while still
    /// holding the exclusive shard write lock, then drop `self` so
    /// [`ShardWriteGuard::drop`] publishes `bytes` and `len` with `Release`
    /// ordering before releasing the lock.
    ///
    /// Consuming `self` guarantees counters are committed at most once per
    /// write guard and no further `ShardState` mutation can follow.
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    fn commit_insert(self, outcome: InsertOutcome) -> InsertOutcome {
        match outcome {
            InsertOutcome::Admitted { evicted_count, .. } => {
                // `insertions` and `evictions` are written exclusively under
                // this shard write lock, so plain load + Release store avoids
                // an atomic RMW while preserving release ordering for `stats()`.
                let next_ins = self
                    .shard
                    .insertions
                    .load(Ordering::Relaxed)
                    .wrapping_add(1);
                self.shard.insertions.store(next_ins, Ordering::Release);
                if evicted_count > 0 {
                    let next_evict = self
                        .shard
                        .evictions
                        .load(Ordering::Relaxed)
                        .wrapping_add(evicted_count as u64);
                    self.shard.evictions.store(next_evict, Ordering::Release);
                }
            }
            InsertOutcome::RejectedTooLarge => {
                // `shards[0].rejected_too_large` is also incremented outside
                // shard locks by `check_insert_gate`, so keep an atomic RMW.
                self.shard
                    .rejected_too_large
                    .fetch_add(1, Ordering::Relaxed);
            }
            InsertOutcome::RejectedByAdmission => {
                let next_rej = self
                    .shard
                    .rejected_by_admission
                    .load(Ordering::Relaxed)
                    .wrapping_add(1);
                self.shard
                    .rejected_by_admission
                    .store(next_rej, Ordering::Relaxed);
            }
        }
        outcome
    }
}

impl Deref for ShardWriteGuard<'_> {
    type Target = ShardState;

    #[inline]
    fn deref(&self) -> &ShardState {
        &self.guard
    }
}

impl DerefMut for ShardWriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut ShardState {
        &mut self.guard
    }
}

impl Drop for ShardWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        // Fields drop after this body, so the lock is still held here.
        self.shard.sync_occupancy(&self.guard);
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
#[deny(clippy::wildcard_enum_match_arm)]
const fn insert_transition(phase: InsertPhase, event: InsertEvent) -> (InsertPhase, InsertAction) {
    use InsertAction as A;
    use InsertEvent as E;
    use InsertPhase as P;
    match phase {
        P::Evaluating => match event {
            E::ExceedsMaxBytes => (P::Done, A::RejectTooLarge),
            E::ZeroEntryCap => (P::Done, A::RejectByAdmission),
            E::ResidentFitsInPlace => (P::Done, A::UpdateInPlace),
            E::AbsentFitsCold => (P::Done, A::AdmitCold),
            E::AbsentNeedsEviction => (P::CheckingAdmissionAbsent, A::ConsultFilter),
            E::ResidentNeedsEviction => (P::CheckingAdmissionResident, A::ConsultFilter),
            E::CandidateOneShot | E::CandidateEligible | E::SweepFailed | E::SweepSucceeded => {
                (P::Done, A::Invalid)
            }
        },
        P::CheckingAdmissionAbsent => match event {
            E::CandidateOneShot => (P::Done, A::RejectByAdmission),
            E::CandidateEligible => (P::SweepingAbsent, A::SweepAll),
            E::ExceedsMaxBytes
            | E::ZeroEntryCap
            | E::ResidentFitsInPlace
            | E::AbsentFitsCold
            | E::ResidentNeedsEviction
            | E::AbsentNeedsEviction
            | E::SweepFailed
            | E::SweepSucceeded => (P::Done, A::Invalid),
        },
        P::CheckingAdmissionResident => match event {
            E::CandidateOneShot => (P::Done, A::RejectByAdmission),
            E::CandidateEligible => (P::SweepingResident, A::SweepExcludingResident),
            E::ExceedsMaxBytes
            | E::ZeroEntryCap
            | E::ResidentFitsInPlace
            | E::AbsentFitsCold
            | E::ResidentNeedsEviction
            | E::AbsentNeedsEviction
            | E::SweepFailed
            | E::SweepSucceeded => (P::Done, A::Invalid),
        },
        P::SweepingAbsent => match event {
            E::SweepFailed => (P::Done, A::RejectByAdmission),
            E::SweepSucceeded => (P::Done, A::StoreNewAfterEvict),
            E::ExceedsMaxBytes
            | E::ZeroEntryCap
            | E::ResidentFitsInPlace
            | E::AbsentFitsCold
            | E::ResidentNeedsEviction
            | E::AbsentNeedsEviction
            | E::CandidateOneShot
            | E::CandidateEligible => (P::Done, A::Invalid),
        },
        P::SweepingResident => match event {
            E::SweepFailed => (P::Done, A::RejectByAdmission),
            E::SweepSucceeded => (P::Done, A::UpdateResidentAfterEvict),
            E::ExceedsMaxBytes
            | E::ZeroEntryCap
            | E::ResidentFitsInPlace
            | E::AbsentFitsCold
            | E::ResidentNeedsEviction
            | E::AbsentNeedsEviction
            | E::CandidateOneShot
            | E::CandidateEligible => (P::Done, A::Invalid),
        },
        P::Done => match event {
            E::ExceedsMaxBytes
            | E::ZeroEntryCap
            | E::ResidentFitsInPlace
            | E::AbsentFitsCold
            | E::ResidentNeedsEviction
            | E::AbsentNeedsEviction
            | E::CandidateOneShot
            | E::CandidateEligible
            | E::SweepFailed
            | E::SweepSucceeded => (P::Done, A::Invalid),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Evicted {
    count: usize,
    bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertOutcome {
    Admitted {
        evicted_count: usize,
        evicted_bytes: usize,
    },
    RejectedTooLarge,
    RejectedByAdmission,
}

impl InsertOutcome {
    const ADMITTED_NO_EVICT: Self = Self::Admitted {
        evicted_count: 0,
        evicted_bytes: 0,
    };

    #[inline]
    const fn admitted(evicted: Evicted) -> Self {
        Self::Admitted {
            evicted_count: evicted.count,
            evicted_bytes: evicted.bytes,
        }
    }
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
        let needed_len = self.len.saturating_add(1);
        if needed_len.saturating_mul(2) <= self.slots.len() {
            return;
        }
        let max_cap = self
            .max_entries
            .saturating_mul(2)
            .checked_next_power_of_two()
            .unwrap_or(MAX_POWER_OF_TWO_USIZE)
            .max(2);
        let new_cap = if self.slots.is_empty() {
            4usize.min(max_cap)
        } else {
            self.slots.len().saturating_mul(2).min(max_cap)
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

    /// Lazily allocate and consult the `TinyLFU` doorkeeper + Count-Min Sketch,
    /// aging resident frequencies when the sketch resets, and returning the
    /// candidate's effective frequency (preserving any resident entry's live
    /// frequency).
    ///
    /// The filter is sized once on first saturation from `max_entries`, bounded
    /// by `max_bytes.min(MAX_BYTE_ESTIMATED_FILTER_CAP).max(self.len)`:
    /// - Small byte budgets keep the filter compact even when `max_entries` is
    ///   huge (non-empty documents weigh at least one byte).
    /// - Large byte budgets that saturate with few entries cap their byte
    ///   estimate at `MAX_BYTE_ESTIMATED_FILTER_CAP` (<= 160 KiB/shard).
    /// - Shards that genuinely hold more than `MAX_BYTE_ESTIMATED_FILTER_CAP`
    ///   entries (including zero-byte `insert_by_sha256` entries) use `self.len`
    ///   as a floor so the filter scales with the actual working set (up to
    ///   [`MAX_FILTER_SHARD_CAP`]) and does not forget repeated queries before
    ///   they cycle back.
    fn consult_admission_filter(&mut self, key_hash: u64, resident: Option<(usize, usize)>) -> u8 {
        let effective_cap = self.max_entries.min(
            self.max_bytes
                .min(MAX_BYTE_ESTIMATED_FILTER_CAP)
                .max(self.len),
        );
        let filter = self
            .admission
            .get_or_insert_with(|| Box::new(TinyLfuFilter::new(effective_cap)));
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
        match resident {
            Some((slot_idx, _)) => {
                let res_freq = self.slots[slot_idx].meta().load(Ordering::Relaxed) & 0x0F;
                cand_freq.max(res_freq)
            }
            None => cand_freq,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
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
                return InsertOutcome::ADMITTED_NO_EVICT;
            }
            InsertAction::AdmitCold => {
                if let Some(filter) = &mut self.admission {
                    filter.note_admitted(key_hash);
                }
                self.store_new(key, key_hash, doc, weight, 1);
                return InsertOutcome::ADMITTED_NO_EVICT;
            }
            InsertAction::ConsultFilter => {}
            InsertAction::SweepAll
            | InsertAction::SweepExcludingResident
            | InsertAction::StoreNewAfterEvict
            | InsertAction::UpdateResidentAfterEvict
            | InsertAction::Invalid => {
                unreachable!("unexpected action from Evaluating: {action:?}")
            }
        }

        // Full shard (or resident weight-increasing update needing room):
        // consult TinyLFU while keeping any resident entry intact in `self.slots`.
        // Every resident has `freq >= 1`, so `eff_freq <= 1` can never win.
        let eff_freq = self.consult_admission_filter(key_hash, resident);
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
            InsertAction::RejectTooLarge
            | InsertAction::UpdateInPlace
            | InsertAction::AdmitCold
            | InsertAction::ConsultFilter
            | InsertAction::StoreNewAfterEvict
            | InsertAction::UpdateResidentAfterEvict
            | InsertAction::Invalid => {
                unreachable!("unexpected action from admission gate: {action:?}")
            }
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
                InsertOutcome::admitted(evicted)
            }
            InsertAction::UpdateResidentAfterEvict => {
                let evicted = evicted.expect("sweep succeeded");
                let (_, old_weight) = resident.expect("resident slot exists");
                let new_slot_idx = self
                    .find_insert_key_idx(&key, key_hash)
                    .expect("resident entry was excluded from eviction and must remain findable");
                self.bytes = self.bytes - old_weight + weight;
                self.slots[new_slot_idx].update_in_place_with_freq(weight, doc, eff_freq);
                InsertOutcome::admitted(evicted)
            }
            InsertAction::RejectTooLarge
            | InsertAction::UpdateInPlace
            | InsertAction::AdmitCold
            | InsertAction::ConsultFilter
            | InsertAction::SweepAll
            | InsertAction::SweepExcludingResident
            | InsertAction::Invalid => {
                unreachable!("unexpected action from sweep outcome: {action:?}")
            }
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
    ) -> Option<Evicted> {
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
        // Victims already passed over by the second sweep. The hand meets them
        // again in selection order, so comparing against only the next one
        // rejects duplicates without rescanning every victim per slot.
        let mut revisited = 0usize;
        let mut victim_count = 0usize;
        let mut freed_bytes = 0usize;
        let max_steps = ring_len.saturating_mul(2);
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
            if cand_freq > victim_freq {
                let next_revisit = match revisited.checked_sub(1) {
                    None => first_victim,
                    Some(extra_idx) => extra_victims.get(extra_idx).copied(),
                };
                if next_revisit == Some(idx) {
                    revisited += 1;
                    continue;
                }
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
        Some(Evicted {
            count: victim_count,
            bytes: freed_bytes,
        })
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
        let capped = shard_cap.min(MAX_FILTER_SHARD_CAP);
        let doorkeeper_reset = capped.saturating_mul(8).max(64);
        // 32 bits per expected insert with 4 hashes gives ~0.019% peak FP rate
        // (< 0.002% average), using only 1 KiB per shard at default settings.
        let doorkeeper_bits = doorkeeper_reset
            .saturating_mul(32)
            .max(1024)
            .checked_next_power_of_two()
            .unwrap_or(MAX_DOORKEEPER_BITS)
            .min(MAX_DOORKEEPER_BITS);
        let doorkeeper_words = doorkeeper_bits / 64;

        let sketch_width = capped
            .saturating_mul(4)
            .max(64)
            .checked_next_power_of_two()
            .unwrap_or(MAX_SKETCH_WIDTH)
            .min(MAX_SKETCH_WIDTH);
        let sketch_row_words = (sketch_width / 16).max(1);
        let sketch_reset = capped.saturating_mul(10).max(64);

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
            if let InsertOutcome::Admitted { evicted_count, .. } = outcome
                && evicted_count >= 2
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
            InsertOutcome::Admitted {
                evicted_count: 0,
                evicted_bytes: 0,
            }
        );
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k1), h1, 1, Arc::clone(&doc2)),
            InsertOutcome::Admitted {
                evicted_count: 0,
                evicted_bytes: 0,
            }
        );
        assert_eq!(
            state.insert_inner(InsertKey::Sha256(k2), h2, 1, Arc::clone(&doc3)),
            InsertOutcome::Admitted {
                evicted_count: 0,
                evicted_bytes: 0,
            }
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
            InsertOutcome::Admitted {
                evicted_count: 2,
                evicted_bytes: 2,
            }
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
            InsertOutcome::Admitted {
                evicted_count: 0,
                evicted_bytes: 0,
            }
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
                InsertOutcome::Admitted { evicted_count, .. } => {
                    if was_resident.is_some() && evicted_count > 0 {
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

    /// Assert that the lock-free `stats()`, `len()`, and `bytes()` match the
    /// exact sum of the locked shard tables, and that every shard's atomic
    /// mirror equals its `ShardState::{len, bytes}`.
    fn assert_atomic_occupancy_exact(cache: &DocumentCache) {
        let mut locked_len = 0usize;
        let mut locked_bytes = 0usize;
        for shard in cache.shards() {
            let guard = shard.read();
            assert_eq!(
                shard.len.load(Ordering::Relaxed),
                guard.len,
                "shard atomic len mirror drifted from ShardState::len"
            );
            assert_eq!(
                shard.bytes.load(Ordering::Relaxed),
                guard.bytes,
                "shard atomic bytes mirror drifted from ShardState::bytes"
            );
            locked_len += guard.len;
            locked_bytes += guard.bytes;
        }
        let stats = cache.stats();
        assert_eq!(stats.entries, locked_len);
        assert_eq!(stats.bytes, locked_bytes);
        assert_eq!(cache.len(), locked_len);
        assert_eq!(cache.bytes(), locked_bytes);
        assert_eq!(cache.is_empty(), locked_len == 0);
    }

    #[test]
    fn lock_free_stats_len_and_bytes_are_exact_and_never_acquire_shard_locks() {
        let doc_a = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc_b = Arc::new(ast::parse("{ b }").into_result().unwrap());

        // Single-shard cache: test inserts, in-place updates (same/shrink/grow),
        // single-victim & multi-victim evictions, removals, and clear().
        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(6)
                .max_bytes(60)
                .max_document_bytes(60),
        );
        assert_eq!(cache.shards().len(), 1);
        assert_atomic_occupancy_exact(&cache);

        // Cold inserts (source + sha256).
        let q1 = "{ q1_ten__ }";
        assert_eq!(q1.len(), 12);
        assert!(cache.insert(q1, Arc::clone(&doc_a)));
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc_a)));
        assert!(cache.insert_by_sha256([2; 32], 10, Arc::clone(&doc_a)));
        assert!(cache.insert_by_sha256([3; 32], 10, Arc::clone(&doc_a)));
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.bytes(), 42);
        assert_atomic_occupancy_exact(&cache);

        // In-place update: same weight, shrink, grow fitting in place.
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc_b)));
        assert_eq!(cache.bytes(), 42);
        assert_atomic_occupancy_exact(&cache);

        assert!(cache.insert_by_sha256([1; 32], 5, Arc::clone(&doc_a)));
        assert_eq!(cache.bytes(), 37);
        assert_atomic_occupancy_exact(&cache);

        assert!(cache.insert_by_sha256([1; 32], 15, Arc::clone(&doc_b)));
        assert_eq!(cache.bytes(), 47);
        assert_atomic_occupancy_exact(&cache);

        // Multi-victim eviction: warm up a large entry so it beats cold residents.
        let mut evicted_admitted = false;
        for _ in 0..8 {
            if cache.insert_by_sha256([9; 32], 40, Arc::clone(&doc_b)) {
                evicted_admitted = true;
                break;
            }
            assert_atomic_occupancy_exact(&cache);
        }
        assert!(
            evicted_admitted,
            "large candidate should trigger multi-victim eviction"
        );
        assert!(cache.stats().evictions >= 2);
        assert_atomic_occupancy_exact(&cache);

        // Proof of zero RwLock acquisitions: hold the exclusive write lock on
        // shard 0 on this very thread and call stats(), len(), is_empty(),
        // bytes(), and Debug formatting. Any RwLock acquisition would deadlock.
        {
            let guard = cache.shards()[0].write();
            let stats = cache.stats();
            assert_eq!(stats.entries, guard.len);
            assert_eq!(stats.bytes, guard.bytes);
            assert_eq!(cache.len(), guard.len);
            assert_eq!(cache.bytes(), guard.bytes);
            assert_eq!(cache.is_empty(), guard.len == 0);
            let dbg = format!("{cache:?}");
            assert!(dbg.contains("observed: false"));
        }

        // Removals (miss + hits).
        assert!(cache.remove("{ nonexistent }").is_none());
        assert_atomic_occupancy_exact(&cache);
        assert!(cache.remove_by_sha256(&[9; 32]).is_some());
        assert_atomic_occupancy_exact(&cache);

        // Clear resets entries and bytes to 0 while preserving cumulative counters.
        let prev_hits = cache.stats().hits;
        let prev_ins = cache.stats().insertions;
        cache.clear();
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes(), 0);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 0);
        assert_eq!(cache.stats().hits, prev_hits);
        assert_eq!(cache.stats().insertions, prev_ins);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn lock_free_stats_multi_shard_exact_across_mutations_and_clear() {
        let doc_a = Arc::new(ast::parse("{ a }").into_result().unwrap());
        // Two shards of 64 entries / 4096 bytes each: even if hash routing
        // sends all 48 keys (1,608 bytes total) to one shard, every insert is
        // admitted cold, so the test never depends on the random hash seed.
        let multi = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(128)
                .max_bytes(8192)
                .max_document_bytes(4096),
        );
        assert_eq!(multi.shards().len(), 2);
        for i in 0..48u8 {
            assert!(multi.insert_by_sha256([i; 32], usize::from(i) + 10, Arc::clone(&doc_a)));
        }
        assert_eq!(multi.len(), 48);
        assert_eq!(multi.bytes(), (10..58).sum::<usize>());
        assert_atomic_occupancy_exact(&multi);
        for i in (0..48u8).step_by(3) {
            assert!(multi.remove_by_sha256(&[i; 32]).is_some());
        }
        assert_atomic_occupancy_exact(&multi);
        multi.clear();
        assert_atomic_occupancy_exact(&multi);
    }

    #[test]
    fn concurrent_stats_reads_under_heavy_mutations_never_deadlock_and_converge() {
        use std::sync::Barrier;
        use std::sync::atomic::AtomicBool;
        use std::thread;

        let cfg = DocumentCacheConfig::new()
            .max_entries(64)
            .max_bytes(2048)
            .max_document_bytes(128);
        let cache = Arc::new(DocumentCache::with_config(cfg));
        let doc = Arc::new(ast::parse("{ field }").into_result().unwrap());
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(6));
        let stat_reads = Arc::new(AtomicUsize::new(0));

        thread::scope(|s| {
            let mut readers = Vec::new();
            for _ in 0..2 {
                let cache = Arc::clone(&cache);
                let done = Arc::clone(&done);
                let start = Arc::clone(&start);
                let reads = Arc::clone(&stat_reads);
                readers.push(s.spawn(move || {
                    start.wait();
                    let mut n = 0usize;
                    while !done.load(Ordering::Acquire) {
                        // Each per-shard mirror read is a value its shard held
                        // under the lock, so even torn cross-shard sums stay
                        // within the global bounds.
                        let st = cache.stats();
                        assert!(st.entries <= cfg.max_entries, "{st:?}");
                        assert!(st.bytes <= cfg.max_bytes, "{st:?}");
                        assert!(cache.len() <= cfg.max_entries);
                        assert!(cache.bytes() <= cfg.max_bytes);
                        n += 1;
                    }
                    reads.fetch_add(n, Ordering::Relaxed);
                }));
            }

            let mut writers = Vec::new();
            for tid in 0..4u64 {
                let cache = Arc::clone(&cache);
                let doc = Arc::clone(&doc);
                let start = Arc::clone(&start);
                writers.push(s.spawn(move || {
                    start.wait();
                    let mut rng = 0xD6E8_FEB8_6659_FD93_u64.wrapping_mul(tid + 1);
                    for step in 0..2_500u32 {
                        rng ^= rng << 13;
                        rng ^= rng >> 7;
                        rng ^= rng << 17;
                        let key_id = u8::try_from(rng % 96).unwrap();
                        let digest = [key_id; 32];
                        let weight = usize::try_from((rng >> 8) % 140).unwrap() + 1;
                        match step % 7 {
                            0..=3 => {
                                cache.insert_by_sha256(digest, weight, Arc::clone(&doc));
                            }
                            4 => {
                                let _ = cache.get_by_sha256(&digest);
                            }
                            5 => {
                                let _ = cache.remove_by_sha256(&digest);
                            }
                            _ => {
                                if step % 350 == 6 && tid == 0 {
                                    cache.clear();
                                } else {
                                    cache.insert_source_str(
                                        &format!("{{ k{key_id} }}"),
                                        Arc::clone(&doc),
                                    );
                                }
                            }
                        }
                    }
                }));
            }

            for w in writers {
                w.join().unwrap();
            }
            done.store(true, Ordering::Release);
            for r in readers {
                r.join().unwrap();
            }
        });

        assert!(stat_reads.load(Ordering::Relaxed) > 0);
        // Once quiescent, lock-free stats/len/bytes must match exact shard sums.
        assert_atomic_occupancy_exact(&cache);
        assert!(cache.len() <= cfg.max_entries);
        assert!(cache.bytes() <= cfg.max_bytes);
        cache.clear();
        assert_atomic_occupancy_exact(&cache);
    }

    /// Test observer that records every callback and re-enters `cache.stats()`,
    /// `cache.len()`, `cache.bytes()`, and `cache.peek(...)` from inside every
    /// callback to prove zero locks are held across callbacks.
    #[derive(Default)]
    struct RecordingObserver {
        cache: std::sync::OnceLock<Arc<DocumentCache>>,
        hits: AtomicU64,
        misses: AtomicU64,
        inserts: AtomicU64,
        insert_bytes: AtomicUsize,
        evict_calls: AtomicU64,
        evicted_entries: AtomicU64,
        evicted_bytes: AtomicUsize,
        reject_too_large: AtomicU64,
        reject_too_large_bytes: AtomicUsize,
        reject_admission: AtomicU64,
        reject_admission_bytes: AtomicUsize,
        reentrant_stats_calls: AtomicU64,
    }

    impl RecordingObserver {
        fn bind(&self, cache: Arc<DocumentCache>) {
            self.cache.set(cache).expect("bind cache once");
        }

        /// Re-enter the cache from inside a callback and check (in these
        /// single-threaded tests) that the counter for the event being
        /// reported was already updated before the callback fired.
        fn check_reentrant(&self, counter_matches: impl FnOnce(&DocumentCacheStats) -> bool) {
            if let Some(cache) = self.cache.get() {
                let st = cache.stats();
                assert!(
                    counter_matches(&st),
                    "callback fired before its stats counter was updated: {st:?}"
                );
                // Takes a read lock on every shard: proves no shard write lock
                // is held across the callback and occupancy is already exact.
                assert_atomic_occupancy_exact(cache);
                let _ = cache.peek("{ probe }");
                self.reentrant_stats_calls.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    impl DocumentCacheObserver for RecordingObserver {
        fn on_hit(&self) {
            let n = self.hits.fetch_add(1, Ordering::Relaxed) + 1;
            self.check_reentrant(|st| st.hits == n);
        }

        fn on_miss(&self) {
            let n = self.misses.fetch_add(1, Ordering::Relaxed) + 1;
            self.check_reentrant(|st| st.misses == n);
        }

        fn on_insert(&self, doc_bytes: usize) {
            let n = self.inserts.fetch_add(1, Ordering::Relaxed) + 1;
            self.insert_bytes.fetch_add(doc_bytes, Ordering::Relaxed);
            self.check_reentrant(|st| st.insertions == n);
        }

        fn on_evict(&self, evicted_count: usize, evicted_bytes: usize) {
            self.evict_calls.fetch_add(1, Ordering::Relaxed);
            let n = self
                .evicted_entries
                .fetch_add(evicted_count as u64, Ordering::Relaxed)
                + evicted_count as u64;
            self.evicted_bytes
                .fetch_add(evicted_bytes, Ordering::Relaxed);
            // `on_evict` precedes `on_insert` for the same admission, whose
            // `insertions` counter is already bumped.
            let inserts = self.inserts.load(Ordering::Relaxed);
            self.check_reentrant(|st| st.evictions == n && st.insertions == inserts + 1);
        }

        fn on_reject_too_large(&self, doc_bytes: usize) {
            let n = self.reject_too_large.fetch_add(1, Ordering::Relaxed) + 1;
            self.reject_too_large_bytes
                .fetch_add(doc_bytes, Ordering::Relaxed);
            self.check_reentrant(|st| st.rejected_too_large == n);
        }

        fn on_reject_admission(&self, doc_bytes: usize) {
            let n = self.reject_admission.fetch_add(1, Ordering::Relaxed) + 1;
            self.reject_admission_bytes
                .fetch_add(doc_bytes, Ordering::Relaxed);
            self.check_reentrant(|st| st.rejected_by_admission == n);
        }
    }

    #[test]
    fn observer_receives_all_events_and_safely_calls_stats_inside_callbacks() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let obs = Arc::new(RecordingObserver::default());
        let cfg = DocumentCacheConfig::new()
            .max_entries(3)
            .max_bytes(40)
            .max_document_bytes(30);
        let cache = Arc::new(DocumentCache::with_config_and_observer(
            cfg,
            Arc::clone(&obs),
        ));
        obs.bind(Arc::clone(&cache));

        assert!(format!("{cache:?}").contains("observed: true"));

        // 1. Misses (normal miss + oversized get miss + sha256 miss).
        assert!(cache.get("{ missing }").is_none());
        assert!(cache.get(&"x".repeat(35)).is_none());
        assert!(cache.get_by_sha256(&[0xAA; 32]).is_none());
        // Peek does not trigger on_hit or on_miss.
        assert!(cache.peek("{ missing }").is_none());
        assert!(cache.peek_by_sha256(&[0xAA; 32]).is_none());
        assert_eq!(obs.misses.load(Ordering::Relaxed), 3);
        assert_eq!(obs.hits.load(Ordering::Relaxed), 0);

        // 2. Cold inserts (3 entries totaling 30 bytes: 10 + 10 + 10).
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc)));
        assert!(cache.insert_by_sha256([2; 32], 10, Arc::clone(&doc)));
        assert!(cache.insert_by_sha256([3; 32], 10, Arc::clone(&doc)));
        assert_eq!(obs.inserts.load(Ordering::Relaxed), 3);
        assert_eq!(obs.insert_bytes.load(Ordering::Relaxed), 30);

        // 3. Hits (get_by_sha256 and get_by_key). Make key 1 hot so it stays.
        for _ in 0..5 {
            assert!(cache.get_by_sha256(&[1; 32]).is_some());
        }
        assert!(cache.get_by_key(&DocumentKey::sha256([2; 32])).is_some());
        // Peek on resident entry must NOT fire on_hit.
        assert!(cache.peek_by_sha256(&[1; 32]).is_some());
        assert_eq!(obs.hits.load(Ordering::Relaxed), 6);

        // 4. Reject too large (exceeds max_document_bytes = 30).
        assert!(!cache.insert_by_sha256([0xFF; 32], 31, Arc::clone(&doc)));
        assert_eq!(obs.reject_too_large.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reject_too_large_bytes.load(Ordering::Relaxed), 31);

        // 5. Reject by admission (one-shot candidate on full cache).
        assert!(!cache.insert_by_sha256([4; 32], 25, Arc::clone(&doc)));
        assert_eq!(obs.reject_admission.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reject_admission_bytes.load(Ordering::Relaxed), 25);

        // 6. Multi-victim eviction: repeat key 4 (weight 25) until admitted.
        // Resident bytes are 30 (10 + 10 + 10) and max_bytes = 40, so fitting
        // 25 bytes requires evicting at least 2 entries (20 bytes freed) ->
        // remaining 10 + 25 = 35 <= 40.
        let mut evicted_ok = false;
        for _ in 0..8 {
            if cache.insert_by_sha256([4; 32], 25, Arc::clone(&doc)) {
                evicted_ok = true;
                break;
            }
        }
        assert!(evicted_ok, "repeated key 4 should evict colder residents");
        assert_eq!(obs.evict_calls.load(Ordering::Relaxed), 1);
        assert_eq!(obs.evicted_entries.load(Ordering::Relaxed), 2);
        assert_eq!(obs.evicted_bytes.load(Ordering::Relaxed), 20);

        // Verify exact 1-to-1 correspondence with lock-free stats().
        let st = cache.stats();
        assert_eq!(obs.hits.load(Ordering::Relaxed), st.hits);
        assert_eq!(obs.misses.load(Ordering::Relaxed), st.misses);
        assert_eq!(obs.inserts.load(Ordering::Relaxed), st.insertions);
        assert_eq!(obs.evicted_entries.load(Ordering::Relaxed), st.evictions);
        assert_eq!(
            obs.reject_too_large.load(Ordering::Relaxed),
            st.rejected_too_large
        );
        assert_eq!(
            obs.reject_admission.load(Ordering::Relaxed),
            st.rejected_by_admission
        );
        // Every callback ran the reentrant check!
        let total_callbacks = st.hits
            + st.misses
            + st.insertions
            + obs.evict_calls.load(Ordering::Relaxed)
            + st.rejected_too_large
            + st.rejected_by_admission;
        assert_eq!(
            obs.reentrant_stats_calls.load(Ordering::Relaxed),
            total_callbacks
        );
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn observer_works_on_disabled_cache_and_is_object_safe() {
        struct NoopObserver;
        impl DocumentCacheObserver for NoopObserver {}

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // Object safety + default no-op impls + `with_observer` builder.
        let dyn_obs: Arc<dyn DocumentCacheObserver> = Arc::new(NoopObserver);
        let cache_dyn = DocumentCache::new().with_observer(Arc::clone(&dyn_obs));
        assert!(format!("{cache_dyn:?}").contains("observed: true"));
        assert!(cache_dyn.insert("{ a }", Arc::clone(&doc)));
        assert!(cache_dyn.get("{ a }").is_some());

        // `with_shared_observer` stores the given `Arc` as is (no re-wrap).
        let shared = DocumentCache::new().with_shared_observer(Arc::clone(&dyn_obs));
        let stored = &shared.observer.as_ref().expect("observer attached").0;
        assert!(Arc::ptr_eq(stored, &dyn_obs));

        // Re-attaching replaces the previous observer.
        let first = Arc::new(RecordingObserver::default());
        let second = Arc::new(RecordingObserver::default());
        let replaced = DocumentCache::new()
            .with_observer(Arc::clone(&first))
            .with_observer(Arc::clone(&second));
        assert!(replaced.get("{ a }").is_none());
        assert_eq!(first.misses.load(Ordering::Relaxed), 0);
        assert_eq!(second.misses.load(Ordering::Relaxed), 1);

        // Disabled cache fires on_miss, on_reject_admission, and on_reject_too_large.
        let obs = Arc::new(RecordingObserver::default());
        let disabled = Arc::new(
            DocumentCache::with_config(
                DocumentCacheConfig::new()
                    .max_entries(0)
                    .max_bytes(100)
                    .max_document_bytes(20),
            )
            .with_observer(Arc::clone(&obs)),
        );
        obs.bind(Arc::clone(&disabled));

        assert!(disabled.get("{ a }").is_none());
        assert!(!disabled.insert_by_sha256([1; 32], 15, Arc::clone(&doc)));
        assert!(!disabled.insert_by_sha256([2; 32], 25, Arc::clone(&doc)));

        let st = disabled.stats();
        assert_eq!(obs.misses.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reject_admission.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reject_admission_bytes.load(Ordering::Relaxed), 15);
        assert_eq!(obs.reject_too_large.load(Ordering::Relaxed), 1);
        assert_eq!(obs.reject_too_large_bytes.load(Ordering::Relaxed), 25);
        assert_eq!(st.misses, 1);
        assert_eq!(st.rejected_by_admission, 1);
        assert_eq!(st.rejected_too_large, 1);
    }

    #[test]
    fn unobserved_cache_behaves_identically_without_observer() {
        let doc = Arc::new(ast::parse("{ hello }").into_result().unwrap());
        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(2)
                .max_bytes(32)
                .max_document_bytes(16),
        );
        assert!(cache.observer.is_none());
        assert!(format!("{cache:?}").contains("observed: false"));

        assert!(cache.get("{ hello }").is_none());
        assert!(cache.insert("{ hello }", Arc::clone(&doc)));
        assert!(cache.get("{ hello }").is_some());
        assert!(!cache.insert("x".repeat(20), Arc::clone(&doc)));

        let st = cache.stats();
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, "{ hello }".len());
        assert_eq!(st.hits, 1);
        assert_eq!(st.misses, 1);
        assert_eq!(st.insertions, 1);
        assert_eq!(st.rejected_too_large, 1);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn document_cache_keeps_send_sync_and_unwind_safety_with_observer() {
        const fn assert_auto<T: Send + Sync + UnwindSafe + RefUnwindSafe>() {}
        assert_auto::<DocumentCache>();
        assert_auto::<Arc<DocumentCache>>();
    }

    #[test]
    fn panicking_shard_mutation_still_syncs_occupancy_mirrors() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(8)
                .max_bytes(100)
                .max_document_bytes(50),
        );
        assert_eq!(cache.shards().len(), 1);
        for i in 1..=3u8 {
            assert!(cache.insert_by_sha256([i; 32], 10, Arc::clone(&doc)));
        }
        assert_atomic_occupancy_exact(&cache);

        // A mutation that removes an entry and then panics while holding the
        // write lock: the mirrors must still reflect the removal.
        let shard = &cache.shards()[0];
        let key_hash = cache.hasher.hash_sha256(&[2; 32]);
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            shard.write_with(|state| {
                let idx = state.find_sha256_idx(key_hash, &[2; 32]).unwrap();
                assert!(state.remove_at(idx).is_some());
                panic!("injected panic mid-mutation");
            })
        }));
        assert!(panicked.is_err());
        assert!(shard.inner.is_poisoned());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.bytes(), 20);
        assert_atomic_occupancy_exact(&cache);

        // Poison recovery: subsequent inserts, updates, removals, and clear()
        // keep the mirrors exact.
        assert!(cache.peek_by_sha256(&[2; 32]).is_none());
        assert!(cache.insert_by_sha256([4; 32], 15, Arc::clone(&doc)));
        assert!(cache.insert_by_sha256([1; 32], 5, Arc::clone(&doc)));
        assert_atomic_occupancy_exact(&cache);
        assert!(cache.remove_by_sha256(&[3; 32]).is_some());
        assert_atomic_occupancy_exact(&cache);
        cache.clear();
        assert_eq!(cache.len(), 0);
        assert_atomic_occupancy_exact(&cache);
    }

    /// Observer that mutates the cache from inside its own callbacks (insert,
    /// remove, clear, lookups) with a depth guard against unbounded recursion.
    #[derive(Default)]
    struct MutatingObserver {
        cache: std::sync::OnceLock<Arc<DocumentCache>>,
        depth: AtomicUsize,
        reentered: AtomicUsize,
    }

    impl MutatingObserver {
        fn reenter(&self, f: impl FnOnce(&DocumentCache)) {
            let Some(cache) = self.cache.get() else {
                return;
            };
            if self.depth.fetch_add(1, Ordering::Relaxed) == 0 {
                f(cache);
                self.reentered.fetch_add(1, Ordering::Relaxed);
            }
            self.depth.fetch_sub(1, Ordering::Relaxed);
        }
    }

    impl DocumentCacheObserver for MutatingObserver {
        fn on_hit(&self) {
            self.reenter(|c| {
                let _ = c.remove_by_sha256(&[0xEE; 32]);
            });
        }

        fn on_miss(&self) {
            self.reenter(|c| {
                let doc = Arc::new(ast::parse("{ m }").into_result().unwrap());
                c.insert_by_sha256([0xEE; 32], 3, doc);
            });
        }

        fn on_insert(&self, _doc_bytes: usize) {
            self.reenter(|c| {
                let _ = c.get_by_sha256(&[0xEE; 32]);
                let _ = c.stats();
            });
        }

        fn on_evict(&self, _evicted_count: usize, _evicted_bytes: usize) {
            self.reenter(DocumentCache::clear);
        }

        fn on_reject_too_large(&self, _doc_bytes: usize) {
            self.reenter(DocumentCache::clear);
        }

        fn on_reject_admission(&self, _doc_bytes: usize) {
            self.reenter(|c| {
                let _ = c.remove("{ nothing }");
            });
        }
    }

    #[test]
    fn observer_can_mutate_cache_reentrantly_without_deadlock() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let obs = Arc::new(MutatingObserver::default());
        let cache = Arc::new(DocumentCache::with_config_and_observer(
            DocumentCacheConfig::new()
                .max_entries(3)
                .max_bytes(40)
                .max_document_bytes(30),
            Arc::clone(&obs),
        ));
        obs.cache.set(Arc::clone(&cache)).ok().unwrap();

        // Miss -> observer inserts 0xEE (whose on_insert is suppressed by the
        // depth guard).
        assert!(cache.get_by_sha256(&[1; 32]).is_none());
        assert!(cache.peek_by_sha256(&[0xEE; 32]).is_some());
        // Insert -> observer performs a nested lookup + stats().
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc)));
        // Hit -> observer removes 0xEE.
        assert!(cache.get_by_sha256(&[1; 32]).is_some());
        assert!(cache.peek_by_sha256(&[0xEE; 32]).is_none());
        assert_atomic_occupancy_exact(&cache);

        // Fill, then force admission rejections and an eviction (observer
        // clears the cache from inside on_evict).
        assert!(cache.insert_by_sha256([2; 32], 10, Arc::clone(&doc)));
        assert!(cache.insert_by_sha256([3; 32], 10, Arc::clone(&doc)));
        let mut admitted = false;
        for _ in 0..8 {
            if cache.insert_by_sha256([4; 32], 25, Arc::clone(&doc)) {
                admitted = true;
                break;
            }
        }
        assert!(admitted);
        assert!(cache.stats().evictions >= 1);
        // on_evict cleared the cache before on_insert of key 4 fired, so the
        // admitted key was cleared too.
        assert!(cache.is_empty());
        assert_atomic_occupancy_exact(&cache);

        // Too large -> observer clears from inside the gate rejection.
        assert!(cache.insert_by_sha256([5; 32], 10, Arc::clone(&doc)));
        assert!(!cache.insert_by_sha256([6; 32], 31, Arc::clone(&doc)));
        assert!(cache.is_empty());
        assert_atomic_occupancy_exact(&cache);
        assert!(obs.reentered.load(Ordering::Relaxed) >= 6);
        assert_eq!(obs.depth.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn panicking_observer_never_poisons_shards_or_tears_counters() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        struct PanicOnInsert;
        impl DocumentCacheObserver for PanicOnInsert {
            fn on_insert(&self, _doc_bytes: usize) {
                panic!("observer panic");
            }
        }

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let cache = DocumentCache::with_config_and_observer(
            DocumentCacheConfig::new().max_entries(4).max_bytes(100),
            PanicOnInsert,
        );
        let r = catch_unwind(AssertUnwindSafe(|| {
            cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc))
        }));
        assert!(r.is_err());
        // The insert completed before the callback: entry, counters, and
        // occupancy are all in place, and no shard lock was poisoned.
        assert!(cache.shards().iter().all(|s| !s.inner.is_poisoned()));
        assert!(cache.peek_by_sha256(&[1; 32]).is_some());
        let st = cache.stats();
        assert_eq!(st.insertions, 1);
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, 10);
        assert_atomic_occupancy_exact(&cache);
        assert!(cache.get_by_sha256(&[1; 32]).is_some());
    }

    /// Thread-safe counting observer that re-enters `stats()` / `len()` /
    /// `bytes()` and a shard read lock (`peek`) from every callback.
    #[derive(Default)]
    struct ConcurrentCountingObserver {
        cache: std::sync::OnceLock<Arc<DocumentCache>>,
        hits: AtomicU64,
        misses: AtomicU64,
        inserts: AtomicU64,
        evicted: AtomicU64,
        reject_too_large: AtomicU64,
        reject_admission: AtomicU64,
    }

    impl ConcurrentCountingObserver {
        fn reenter(&self) {
            if let Some(cache) = self.cache.get() {
                let st = cache.stats();
                assert!(st.entries <= cache.config().max_entries);
                assert!(st.bytes <= cache.config().max_bytes);
                let _ = (cache.len(), cache.bytes(), cache.peek("{ probe }"));
            }
        }
    }

    impl DocumentCacheObserver for ConcurrentCountingObserver {
        fn on_hit(&self) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            self.reenter();
        }
        fn on_miss(&self) {
            self.misses.fetch_add(1, Ordering::Relaxed);
            self.reenter();
        }
        fn on_insert(&self, _doc_bytes: usize) {
            self.inserts.fetch_add(1, Ordering::Relaxed);
            self.reenter();
        }
        fn on_evict(&self, evicted_count: usize, _evicted_bytes: usize) {
            self.evicted
                .fetch_add(evicted_count as u64, Ordering::Relaxed);
            self.reenter();
        }
        fn on_reject_too_large(&self, _doc_bytes: usize) {
            self.reject_too_large.fetch_add(1, Ordering::Relaxed);
            self.reenter();
        }
        fn on_reject_admission(&self, _doc_bytes: usize) {
            self.reject_admission.fetch_add(1, Ordering::Relaxed);
            self.reenter();
        }
    }

    #[test]
    fn concurrent_observer_counts_converge_exactly_to_stats() {
        use std::sync::Barrier;
        use std::thread;

        let cfg = DocumentCacheConfig::new()
            .max_entries(48)
            .max_bytes(1024)
            .max_document_bytes(96);
        let obs = Arc::new(ConcurrentCountingObserver::default());
        let cache = Arc::new(DocumentCache::with_config_and_observer(
            cfg,
            Arc::clone(&obs),
        ));
        obs.cache.set(Arc::clone(&cache)).ok().unwrap();
        let doc = Arc::new(ast::parse("{ field }").into_result().unwrap());
        let start = Barrier::new(4);

        thread::scope(|s| {
            for tid in 0..4u64 {
                let cache = &cache;
                let doc = &doc;
                let start = &start;
                s.spawn(move || {
                    start.wait();
                    let mut rng = 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(tid + 1);
                    for step in 0..2_000u32 {
                        rng ^= rng << 13;
                        rng ^= rng >> 7;
                        rng ^= rng << 17;
                        let key_id = u8::try_from(rng % 80).unwrap();
                        let digest = [key_id; 32];
                        // Includes oversize weights (> 96) to hit rejections.
                        let weight = usize::try_from((rng >> 8) % 110).unwrap() + 1;
                        match step % 6 {
                            0..=2 => {
                                cache.insert_by_sha256(digest, weight, Arc::clone(doc));
                            }
                            3 | 4 => {
                                let _ = cache.get_by_sha256(&digest);
                            }
                            _ => {
                                if step % 500 == 5 && tid == 1 {
                                    cache.clear();
                                } else {
                                    let _ = cache.remove_by_sha256(&digest);
                                }
                            }
                        }
                    }
                });
            }
        });

        let st = cache.stats();
        assert_eq!(obs.hits.load(Ordering::Relaxed), st.hits);
        assert_eq!(obs.misses.load(Ordering::Relaxed), st.misses);
        assert_eq!(obs.inserts.load(Ordering::Relaxed), st.insertions);
        assert_eq!(obs.evicted.load(Ordering::Relaxed), st.evictions);
        assert_eq!(
            obs.reject_too_large.load(Ordering::Relaxed),
            st.rejected_too_large
        );
        assert_eq!(
            obs.reject_admission.load(Ordering::Relaxed),
            st.rejected_by_admission
        );
        assert!(st.hits > 0 && st.misses > 0 && st.insertions > 0);
        assert!(st.rejected_too_large > 0);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn panicking_on_evict_still_notifies_on_insert_without_poisoning_or_drift() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        #[derive(Default)]
        struct PanicOnEvictObserver {
            cache: std::sync::OnceLock<Arc<DocumentCache>>,
            evict_calls: AtomicU64,
            evicted_entries: AtomicU64,
            insert_calls: AtomicU64,
            insert_bytes: AtomicUsize,
        }

        impl DocumentCacheObserver for PanicOnEvictObserver {
            fn on_evict(&self, evicted_count: usize, _evicted_bytes: usize) {
                self.evict_calls.fetch_add(1, Ordering::Relaxed);
                self.evicted_entries
                    .fetch_add(evicted_count as u64, Ordering::Relaxed);
                panic!("on_evict boom");
            }

            fn on_insert(&self, doc_bytes: usize) {
                self.insert_calls.fetch_add(1, Ordering::Relaxed);
                self.insert_bytes.fetch_add(doc_bytes, Ordering::Relaxed);
                // Prove no shard lock is held even when called during unwind.
                if let Some(cache) = self.cache.get() {
                    let st = cache.stats();
                    assert_eq!(st.insertions, self.insert_calls.load(Ordering::Relaxed));
                    let _ = cache.peek("{ probe }");
                }
            }
        }

        let doc_a = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let doc_b = Arc::new(ast::parse("{ b }").into_result().unwrap());
        let obs = Arc::new(PanicOnEvictObserver::default());
        let cache = Arc::new(DocumentCache::with_config_and_observer(
            DocumentCacheConfig::new()
                .max_entries(1)
                .max_bytes(30)
                .max_document_bytes(30),
            Arc::clone(&obs),
        ));
        obs.cache.set(Arc::clone(&cache)).ok().unwrap();

        // Cold insert key 1 (weight 10).
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc_a)));
        assert_eq!(obs.insert_calls.load(Ordering::Relaxed), 1);

        // First attempt on key 2 is rejected at the doorkeeper (one-shot).
        assert!(!cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc_b)));
        // Second attempt beats cold key 1, evicting it and triggering on_evict panic.
        let res = catch_unwind(AssertUnwindSafe(|| {
            cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc_b))
        }));
        let err = res.expect_err("on_evict panic must propagate to caller");
        assert_eq!(err.downcast_ref::<&str>(), Some(&"on_evict boom"));

        // Shard is unpoisoned, entry 2 is resident, stats are exact, AND
        // observer received on_insert despite on_evict panicking!
        assert!(cache.shards().iter().all(|s| !s.inner.is_poisoned()));
        assert!(cache.peek_by_sha256(&[1; 32]).is_none());
        assert!(cache.peek_by_sha256(&[2; 32]).is_some());
        let st = cache.stats();
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, 20);
        assert_eq!(st.insertions, 2);
        assert_eq!(st.evictions, 1);
        assert_eq!(obs.evict_calls.load(Ordering::Relaxed), 1);
        assert_eq!(obs.evicted_entries.load(Ordering::Relaxed), 1);
        assert_eq!(obs.insert_calls.load(Ordering::Relaxed), 2);
        assert_eq!(obs.insert_bytes.load(Ordering::Relaxed), 30);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn panicking_on_evict_and_on_insert_never_double_panic_aborts() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        #[derive(Default)]
        struct DoublePanicObserver {
            evict_attempts: AtomicU64,
            insert_attempts: AtomicU64,
            panic_insert: std::sync::atomic::AtomicBool,
        }

        impl DocumentCacheObserver for DoublePanicObserver {
            fn on_evict(&self, _evicted_count: usize, _evicted_bytes: usize) {
                self.evict_attempts.fetch_add(1, Ordering::Relaxed);
                panic!("primary on_evict panic");
            }

            fn on_insert(&self, _doc_bytes: usize) {
                self.insert_attempts.fetch_add(1, Ordering::Relaxed);
                assert!(
                    !self.panic_insert.load(Ordering::Relaxed),
                    "secondary on_insert panic"
                );
            }
        }

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let obs = Arc::new(DoublePanicObserver::default());
        let cache = DocumentCache::with_config_and_observer(
            DocumentCacheConfig::new()
                .max_entries(1)
                .max_bytes(30)
                .max_document_bytes(30),
            Arc::clone(&obs),
        );

        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc)));
        obs.panic_insert.store(true, Ordering::Relaxed);
        assert!(!cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc)));

        // Both on_evict AND on_insert panic: must NOT abort the process, and
        // the original on_evict panic propagates cleanly.
        let res = catch_unwind(AssertUnwindSafe(|| {
            cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc))
        }));
        let err = res.expect_err("original on_evict panic must propagate");
        assert_eq!(err.downcast_ref::<&str>(), Some(&"primary on_evict panic"));
        assert_eq!(obs.evict_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(obs.insert_attempts.load(Ordering::Relaxed), 2);
        assert!(cache.shards().iter().all(|s| !s.inner.is_poisoned()));
        assert_eq!(cache.stats().insertions, 2);
        assert_eq!(cache.stats().evictions, 1);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn on_insert_panic_payload_with_panicking_drop_never_aborts() {
        use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};

        struct DropBomb;

        impl Drop for DropBomb {
            fn drop(&mut self) {
                panic!("payload drop boom");
            }
        }

        struct BombObserver;

        impl DocumentCacheObserver for BombObserver {
            fn on_evict(&self, _evicted_count: usize, _evicted_bytes: usize) {
                panic!("primary on_evict panic");
            }

            fn on_insert(&self, doc_bytes: usize) {
                if doc_bytes == 20 {
                    panic_any(DropBomb);
                }
            }
        }

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let cache = DocumentCache::with_config_and_observer(
            DocumentCacheConfig::new()
                .max_entries(1)
                .max_bytes(30)
                .max_document_bytes(30),
            BombObserver,
        );
        assert!(cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc)));
        assert!(!cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc)));

        // Dropping the secondary payload while `on_evict` is unwinding would
        // abort the process, so the guard must leak it instead.
        let err = catch_unwind(AssertUnwindSafe(|| {
            cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc))
        }))
        .expect_err("original on_evict panic must propagate");
        assert_eq!(err.downcast_ref::<&str>(), Some(&"primary on_evict panic"));
        assert_eq!(cache.stats().insertions, 2);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn single_shard_stats_never_exposes_torn_occupancy_before_counters() {
        use std::sync::Barrier;
        use std::sync::atomic::AtomicBool;
        use std::thread;

        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // Stress across fresh single-shard caches so we repeatedly hit the
        // exact 0 -> 1 cold-insert and 10B -> 20B evicting-insert transitions.
        for _ in 0..400 {
            let cache = Arc::new(DocumentCache::with_config(
                DocumentCacheConfig::new()
                    .max_entries(1)
                    .max_bytes(20)
                    .max_document_bytes(20),
            ));
            assert_eq!(cache.shards().len(), 1);
            let done = Arc::new(AtomicBool::new(false));
            let start = Arc::new(Barrier::new(2));

            thread::scope(|s| {
                let c_reader = Arc::clone(&cache);
                let d_reader = Arc::clone(&done);
                let b_reader = Arc::clone(&start);
                let reader = s.spawn(move || {
                    b_reader.wait();
                    while !d_reader.load(Ordering::Acquire) {
                        let st = c_reader.stats();
                        assert!(
                            (st.entries as u64) <= st.insertions,
                            "torn cold-insert stats: entries={} > insertions={} ({st:?})",
                            st.entries,
                            st.insertions
                        );
                        assert!(
                            st.evictions <= st.insertions,
                            "torn eviction stats: evictions={} > insertions={} ({st:?})",
                            st.evictions,
                            st.insertions
                        );
                        if st.bytes == 20 {
                            assert!(
                                st.evictions >= 1,
                                "torn post-eviction stats: bytes=20 with evictions=0 ({st:?})"
                            );
                        }
                    }
                });

                start.wait();
                let admitted = [
                    cache.insert_by_sha256([1; 32], 10, Arc::clone(&doc)),
                    cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc)),
                    cache.insert_by_sha256([2; 32], 20, Arc::clone(&doc)),
                ];
                // Stop the reader before asserting so a failure cannot leave
                // `thread::scope` joining a reader that never exits.
                done.store(true, Ordering::Release);
                reader.join().unwrap();
                assert_eq!(admitted, [true, false, true]);
            });
        }
    }

    #[test]
    fn insert_and_publish_updates_counters_before_unlock_and_observer_notification() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let cache = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(1)
                .max_bytes(20)
                .max_document_bytes(20),
        );
        assert_eq!(cache.shards().len(), 1);
        let shard = &cache.shards()[0];

        // 1. Cold insert via `insert_and_publish` (WITHOUT calling `notify_insert` yet):
        // counters and occupancy MUST already match immediately after unlock.
        let k1 = [1u8; 32];
        let h1 = cache.hasher.hash_sha256(&k1);
        assert_eq!(
            shard.insert_and_publish(InsertKey::Sha256(k1), h1, 10, Arc::clone(&doc)),
            InsertOutcome::ADMITTED_NO_EVICT
        );
        let st = cache.stats();
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, 10);
        assert_eq!(st.insertions, 1);
        assert_eq!(st.evictions, 0);
        assert_eq!(st.rejected_by_admission, 0);
        assert_eq!(st.rejected_too_large, 0);

        // 2. Oversized shard-level rejection via `insert_and_publish`.
        let k_big = [9u8; 32];
        let h_big = cache.hasher.hash_sha256(&k_big);
        assert_eq!(
            shard.insert_and_publish(InsertKey::Sha256(k_big), h_big, 25, Arc::clone(&doc)),
            InsertOutcome::RejectedTooLarge
        );
        let st = cache.stats();
        assert_eq!(st.rejected_too_large, 1);
        assert_eq!(st.entries, 1);

        // 3. One-shot admission rejection via `insert_and_publish`.
        let k2 = [2u8; 32];
        let h2 = cache.hasher.hash_sha256(&k2);
        assert_eq!(
            shard.insert_and_publish(InsertKey::Sha256(k2), h2, 20, Arc::clone(&doc)),
            InsertOutcome::RejectedByAdmission
        );
        let st = cache.stats();
        assert_eq!(st.rejected_by_admission, 1);
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, 10);

        // 4. Evicting insert via `insert_and_publish`: `evictions` AND `insertions`
        // AND `bytes` are all already published immediately after unlock.
        assert_eq!(
            shard.insert_and_publish(InsertKey::Sha256(k2), h2, 20, Arc::clone(&doc)),
            InsertOutcome::Admitted {
                evicted_count: 1,
                evicted_bytes: 10,
            }
        );
        let st = cache.stats();
        assert_eq!(st.entries, 1);
        assert_eq!(st.bytes, 20);
        assert_eq!(st.insertions, 2);
        assert_eq!(st.evictions, 1);
        assert_atomic_occupancy_exact(&cache);
    }

    #[test]
    fn notify_transition_agrees_with_spec_on_every_pair() {
        use NotifyAction as A;
        use NotifyEvent as E;
        use NotifyPhase as P;

        let phases = [
            P::PendingEvict,
            P::PendingInsert,
            P::UnwindingInsert,
            P::Done,
        ];
        let events = [
            E::EvictCompleted,
            E::EvictPanicked,
            E::InsertCompleted,
            E::InsertPanicked,
        ];
        let mut checked = 0usize;
        for p in phases {
            for ev in events {
                let expected = match (p, ev) {
                    (P::PendingEvict, E::EvictCompleted) => (P::PendingInsert, A::CallInsert),
                    (P::PendingEvict, E::EvictPanicked) => {
                        (P::UnwindingInsert, A::CallInsertCatchingPanic)
                    }
                    (P::PendingInsert, E::InsertCompleted) => (P::Done, A::FinishOk),
                    (P::PendingInsert, E::InsertPanicked) => (P::Done, A::PropagatePanic),
                    (P::UnwindingInsert, E::InsertCompleted | E::InsertPanicked) => {
                        (P::Done, A::ResumeEvictPanic)
                    }
                    _ => (P::Done, A::Invalid),
                };
                assert_eq!(
                    notify_transition(p, ev),
                    expected,
                    "mismatch on ({p:?}, {ev:?})"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 16);
    }

    #[test]
    fn cache_insert_gate_and_insert_transition_agree_with_spec_on_every_pair() {
        use CacheGateAction as GA;
        use CacheMode as CM;
        use InsertAction as IA;
        use InsertEvent as IE;
        use InsertPhase as IP;
        use WeightFit as WF;

        let mut gate_checked = 0usize;
        for mode in [CM::Disabled, CM::Enabled] {
            for fit in [WF::WithinLimit, WF::ExceedsLimit] {
                let expected = match (mode, fit) {
                    (_, WF::ExceedsLimit) => GA::RejectTooLarge,
                    (CM::Disabled, WF::WithinLimit) => GA::RejectByAdmission,
                    (CM::Enabled, WF::WithinLimit) => GA::ProceedToShard,
                };
                assert_eq!(
                    cache_insert_gate(mode, fit),
                    expected,
                    "gate mismatch on ({mode:?}, {fit:?})"
                );
                gate_checked += 1;
            }
        }
        assert_eq!(gate_checked, 4);

        let phases = [
            IP::Evaluating,
            IP::CheckingAdmissionAbsent,
            IP::CheckingAdmissionResident,
            IP::SweepingAbsent,
            IP::SweepingResident,
            IP::Done,
        ];
        let events = [
            IE::ExceedsMaxBytes,
            IE::ZeroEntryCap,
            IE::ResidentFitsInPlace,
            IE::AbsentFitsCold,
            IE::ResidentNeedsEviction,
            IE::AbsentNeedsEviction,
            IE::CandidateOneShot,
            IE::CandidateEligible,
            IE::SweepFailed,
            IE::SweepSucceeded,
        ];
        let mut ins_checked = 0usize;
        for p in phases {
            for ev in events {
                let expected = match (p, ev) {
                    (IP::Evaluating, IE::ExceedsMaxBytes) => (IP::Done, IA::RejectTooLarge),
                    (IP::Evaluating, IE::ZeroEntryCap)
                    | (
                        IP::CheckingAdmissionAbsent | IP::CheckingAdmissionResident,
                        IE::CandidateOneShot,
                    )
                    | (IP::SweepingAbsent | IP::SweepingResident, IE::SweepFailed) => {
                        (IP::Done, IA::RejectByAdmission)
                    }
                    (IP::Evaluating, IE::ResidentFitsInPlace) => (IP::Done, IA::UpdateInPlace),
                    (IP::Evaluating, IE::AbsentFitsCold) => (IP::Done, IA::AdmitCold),
                    (IP::Evaluating, IE::AbsentNeedsEviction) => {
                        (IP::CheckingAdmissionAbsent, IA::ConsultFilter)
                    }
                    (IP::Evaluating, IE::ResidentNeedsEviction) => {
                        (IP::CheckingAdmissionResident, IA::ConsultFilter)
                    }
                    (IP::CheckingAdmissionAbsent, IE::CandidateEligible) => {
                        (IP::SweepingAbsent, IA::SweepAll)
                    }
                    (IP::CheckingAdmissionResident, IE::CandidateEligible) => {
                        (IP::SweepingResident, IA::SweepExcludingResident)
                    }
                    (IP::SweepingAbsent, IE::SweepSucceeded) => (IP::Done, IA::StoreNewAfterEvict),
                    (IP::SweepingResident, IE::SweepSucceeded) => {
                        (IP::Done, IA::UpdateResidentAfterEvict)
                    }
                    _ => (IP::Done, IA::Invalid),
                };
                assert_eq!(
                    insert_transition(p, ev),
                    expected,
                    "insert_transition mismatch on ({p:?}, {ev:?})"
                );
                ins_checked += 1;
            }
        }
        assert_eq!(ins_checked, 60);
    }

    #[test]
    fn tiny_lfu_filter_clamps_huge_shard_cap_without_overflow_or_oom() {
        for shard_cap in [
            0usize,
            1,
            32,
            MAX_FILTER_SHARD_CAP,
            MAX_FILTER_SHARD_CAP + 1,
            1 << 20,
            1 << 30,
            1usize << (usize::BITS - 9),
            (1usize << (usize::BITS - 9)) + 1,
            usize::MAX / 32,
            usize::MAX / 2,
            usize::MAX,
        ] {
            let mut filter = TinyLfuFilter::new(shard_cap);
            let doorkeeper_bits = filter.doorkeeper.len() * 64;
            assert!(doorkeeper_bits.is_power_of_two());
            assert_eq!(filter.doorkeeper_bit_mask, doorkeeper_bits - 1);
            assert!(
                doorkeeper_bits <= MAX_DOORKEEPER_BITS,
                "doorkeeper too large for shard_cap={shard_cap}: {doorkeeper_bits} bits"
            );

            let sketch_width = filter.sketch_row_words * 16;
            assert!(sketch_width.is_power_of_two());
            assert_eq!(filter.sketch_col_mask, sketch_width - 1);
            assert_eq!(filter.sketch.len(), filter.sketch_row_words * 4);
            assert!(
                sketch_width <= MAX_SKETCH_WIDTH,
                "sketch too large for shard_cap={shard_cap}: {sketch_width} cols"
            );

            // Exercise all filter operations to verify indexing and masks stay in bounds.
            filter.note_admitted(0x1111_2222_3333_4444);
            assert_eq!(filter.record_candidate(0xDEAD_BEEF_CAFE_BABE), (1, false));
            let (freq, _) = filter.record_candidate(0xDEAD_BEEF_CAFE_BABE);
            assert!(freq >= 2);
            filter.clear();
        }
    }

    #[test]
    fn huge_max_entries_configs_never_overflow_filter_or_table_sizing() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // 1. Default max_bytes (4 MiB) + max_document_bytes (64 KiB) with
        // max_entries(usize::MAX): 32 shards of 128 KiB each. Inserting 65
        // distinct 64 KiB entries guarantees at least one shard fills by bytes
        // and lazily allocates `TinyLfuFilter`.
        let byte_bounded =
            DocumentCache::with_config(DocumentCacheConfig::new().max_entries(usize::MAX));
        assert_eq!(byte_bounded.shards().len(), MAX_SHARDS);
        let mut rejected_key = None;
        for i in 0..=64u8 {
            let key = [i; 32];
            if !byte_bounded.insert_by_sha256(key, 64 * 1024, Arc::clone(&doc)) {
                rejected_key = Some(key);
                break;
            }
        }
        let key =
            rejected_key.expect("65 x 64 KiB inserts must saturate at least one 128 KiB shard");
        // Second insert of the same key passes the doorkeeper and evicts a cold resident.
        assert!(byte_bounded.insert_by_sha256(key, 64 * 1024, Arc::clone(&doc)));
        assert!(byte_bounded.stats().evictions >= 1);
        assert_atomic_occupancy_exact(&byte_bounded);
        // Byte-bounded shards that saturate with only a couple of 64 KiB docs
        // must stay at the byte-estimated cap (<= 160 KiB/shard), not jump to
        // the 5 MiB hard ceiling.
        for shard in byte_bounded.shards() {
            let guard = shard.read();
            if let Some(filter) = &guard.admission {
                assert!(
                    filter.doorkeeper.len() * mem::size_of::<u64>() <= 128 * 1024,
                    "byte-bounded shard allocated oversized doorkeeper: {} bytes",
                    filter.doorkeeper.len() * mem::size_of::<u64>()
                );
            }
        }

        // 2. Single-shard max_entries(usize::MAX): exercises BOTH
        // `ensure_capacity_for_one_more` (where `max_entries * 2` overflows
        // `next_power_of_two`) and byte-bounded `TinyLfuFilter` sizing.
        let single = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(usize::MAX)
                .max_bytes(64)
                .max_document_bytes(64),
        );
        assert_eq!(single.shards().len(), 1);
        // Insert 6 small entries (6 * 10 = 60 bytes), forcing table growth past 4 slots.
        for i in 0..6u8 {
            assert!(single.insert_by_sha256([i; 32], 10, Arc::clone(&doc)));
        }
        assert_eq!(single.len(), 6);
        assert_eq!(single.bytes(), 60);
        // 7th entry exceeds 64 bytes -> one-shot rejection allocates TinyLfuFilter,
        // second attempt evicts a cold resident.
        assert!(!single.insert_by_sha256([99; 32], 10, Arc::clone(&doc)));
        assert!(single.insert_by_sha256([99; 32], 10, Arc::clone(&doc)));
        assert!(single.bytes() <= 64);
        assert_atomic_occupancy_exact(&single);
        // Byte-bounded 64-byte shard should keep its doorkeeper compact rather
        // than sizing to the global max cap.
        {
            let guard = single.shards()[0].read();
            let filter = guard.admission.as_ref().expect("filter lazily allocated");
            assert!(
                filter.doorkeeper.len() * mem::size_of::<u64>() <= 4 * 1024,
                "64-byte shard should allocate a compact doorkeeper, got {} bytes",
                filter.doorkeeper.len() * mem::size_of::<u64>()
            );
        }

        // 3. Two-shard max_entries(usize::MAX): shard `max_entries` is
        // `usize::MAX / 2 + 1`, which also overflows `saturating_mul(2).next_power_of_two()`.
        let two_shard = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(usize::MAX)
                .max_bytes(2048)
                .max_document_bytes(1024),
        );
        assert_eq!(two_shard.shards().len(), 2);
        for i in 0..10u8 {
            two_shard.insert_by_sha256([i; 32], 512, Arc::clone(&doc));
        }
        assert!(two_shard.bytes() <= 2048);
        assert_atomic_occupancy_exact(&two_shard);

        // 4. Boundary `max_entries` around `1 << (usize::BITS - 2)` where
        // `max_entries.saturating_mul(2)` crosses the `next_power_of_two` limit
        // in `ShardState::ensure_capacity_for_one_more`.
        for boundary_entries in [
            1usize << (usize::BITS - 2),
            (1usize << (usize::BITS - 2)) + 1,
            usize::MAX,
        ] {
            let mut state = ShardState::new(boundary_entries, 32);
            for i in 0..8u8 {
                let outcome = state.insert_inner(
                    InsertKey::Sha256([i; 32]),
                    u64::from(i).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                    4,
                    Arc::clone(&doc),
                );
                assert_eq!(outcome, InsertOutcome::ADMITTED_NO_EVICT);
            }
            assert!(state.slots.len().is_power_of_two());
            assert!(state.slots.len() >= 16);
            assert_table_consistent(&state);
            let h = 0xCAFE_BABE_1234_5678_u64;
            assert_eq!(
                state.insert_inner(InsertKey::Sha256([99; 32]), h, 4, Arc::clone(&doc)),
                InsertOutcome::RejectedByAdmission
            );
            assert!(matches!(
                state.insert_inner(InsertKey::Sha256([99; 32]), h, 4, Arc::clone(&doc)),
                InsertOutcome::Admitted {
                    evicted_count: 1,
                    evicted_bytes: 4
                }
            ));
            assert_table_consistent(&state);
        }
    }

    #[test]
    fn huge_max_bytes_and_max_document_bytes_never_overflow_on_insert_or_eviction() {
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());

        // 1. Huge max_bytes and max_document_bytes (usize::MAX across all three bounds).
        let huge_all = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(usize::MAX)
                .max_bytes(usize::MAX)
                .max_document_bytes(usize::MAX),
        );
        assert_eq!(huge_all.shards().len(), 1);
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];
        assert!(huge_all.insert_by_sha256(k1, usize::MAX, Arc::clone(&doc)));
        assert_eq!(huge_all.bytes(), usize::MAX);
        // In-place update at usize::MAX must not overflow (bumps k1's freq to 2).
        assert!(huge_all.insert_by_sha256(k1, usize::MAX, Arc::clone(&doc)));
        // Second key cannot fit: attempt 1 enters doorkeeper (freq 1), attempt 2
        // ties k1 (freq 2), attempt 3 beats k1 (freq 3 > 2), evicts k1, and admits k2.
        assert!(!huge_all.insert_by_sha256(k2, 1, Arc::clone(&doc)));
        assert!(!huge_all.insert_by_sha256(k2, 1, Arc::clone(&doc)));
        assert!(huge_all.insert_by_sha256(k2, 1, Arc::clone(&doc)));
        assert_eq!(huge_all.len(), 1);
        assert_eq!(huge_all.bytes(), 1);
        assert!(huge_all.peek_by_sha256(&k1).is_none());
        assert!(huge_all.peek_by_sha256(&k2).is_some());
        assert_atomic_occupancy_exact(&huge_all);

        // 2. Small max_entries with huge max_bytes & max_document_bytes.
        let entry_bounded_huge_bytes = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(2)
                .max_bytes(usize::MAX)
                .max_document_bytes(usize::MAX),
        );
        assert!(entry_bounded_huge_bytes.insert_by_sha256(
            [1; 32],
            usize::MAX / 2,
            Arc::clone(&doc)
        ));
        assert!(entry_bounded_huge_bytes.insert_by_sha256(
            [2; 32],
            usize::MAX - usize::MAX / 2,
            Arc::clone(&doc)
        ));
        assert_eq!(entry_bounded_huge_bytes.bytes(), usize::MAX);
        assert!(!entry_bounded_huge_bytes.insert_by_sha256([3; 32], 10, Arc::clone(&doc)));
        assert!(entry_bounded_huge_bytes.insert_by_sha256([3; 32], 10, Arc::clone(&doc)));
        assert_eq!(entry_bounded_huge_bytes.len(), 2);
        assert_atomic_occupancy_exact(&entry_bounded_huge_bytes);

        // 3. Multi-shard huge max_entries + huge max_bytes with normal max_document_bytes.
        let multi_huge = DocumentCache::with_config(
            DocumentCacheConfig::new()
                .max_entries(usize::MAX)
                .max_bytes(usize::MAX)
                .max_document_bytes(64 * 1024),
        );
        assert_eq!(multi_huge.shards().len(), MAX_SHARDS);
        for i in 0..16u8 {
            assert!(multi_huge.insert_by_sha256([i; 32], 1024, Arc::clone(&doc)));
        }
        assert_eq!(multi_huge.len(), 16);
        assert_eq!(multi_huge.bytes(), 16 * 1024);
        assert_atomic_occupancy_exact(&multi_huge);
    }

    #[test]
    fn two_pass_sweep_never_counts_a_victim_twice() {
        // 8 residents of 10 bytes fill the shard. Every mix of visited bits is tried;
        // freeing the whole shard then usually needs the second CLOCK pass, which
        // meets the first pass's victims again.
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        for visited_mask in 0..=u8::MAX {
            let mut state = ShardState::new(usize::MAX, 80);
            for i in 0..8u8 {
                assert_eq!(
                    state.insert_inner(
                        InsertKey::Sha256([i; 32]),
                        u64::from(i),
                        10,
                        Arc::clone(&doc)
                    ),
                    InsertOutcome::ADMITTED_NO_EVICT
                );
            }
            for i in 0..8u8 {
                let visited = if visited_mask & (1 << i) == 0 {
                    0
                } else {
                    VISITED_BIT
                };
                let idx = state.find_sha256_idx(u64::from(i), &[i; 32]).unwrap();
                state.slots[idx]
                    .meta()
                    .store(visited | 1, Ordering::Relaxed);
            }
            // Start mid-ring so the hand also wraps.
            state.clock_hand = 5;
            assert_eq!(
                state.evict_for_admission(2, 80, None),
                Some(Evicted {
                    count: 8,
                    bytes: 80
                }),
                "visited_mask={visited_mask:#010b}"
            );
            assert_eq!((state.len, state.bytes), (0, 0));
            assert!(state.slots.iter().all(Entry::is_empty));
        }

        // A resident too hot to evict forces both full passes, then fails
        // without mutating the shard.
        let mut state = ShardState::new(usize::MAX, 80);
        for i in 0..8u8 {
            state.store_new(
                InsertKey::Sha256([i; 32]),
                u64::from(i),
                Arc::clone(&doc),
                10,
                if i == 3 { MAX_FREQ } else { 1 },
            );
        }
        assert_eq!(state.evict_for_admission(2, 80, None), None);
        assert_eq!((state.len, state.bytes), (8, 80));
    }

    #[test]
    fn large_shard_above_byte_estimate_cap_still_admits_cycled_queries() {
        // A shard genuinely holding 8,192 entries (above
        // MAX_BYTE_ESTIMATED_FILTER_CAP = 4,096) must size its filter to its
        // actual working set (`self.len`), not clamp to 4,096. Otherwise a
        // 36,000-query working-set shift resets a 4,096-capped doorkeeper
        // (reset = 32,768) mid-cycle and drops repeated queries on round 2.
        const SHARD_ENTRIES: usize = 8_192;
        const CYCLED_QUERIES: u64 = 36_000;
        const SAMPLE: u64 = 256;
        let doc = Arc::new(ast::parse("{ a }").into_result().unwrap());
        let mut state = ShardState::new(SHARD_ENTRIES, usize::MAX);

        let key_for = |id: u64| -> ([u8; 32], u64) {
            let mut digest = [0u8; 32];
            digest[..8].copy_from_slice(&id.to_le_bytes());
            (digest, mix64(id))
        };

        for id in 0..SHARD_ENTRIES as u64 {
            let (digest, hash) = key_for(id);
            assert_eq!(
                state.insert_inner(InsertKey::Sha256(digest), hash, 16, Arc::clone(&doc)),
                InsertOutcome::ADMITTED_NO_EVICT
            );
        }
        assert_eq!(state.len, SHARD_ENTRIES);

        // Round 1: unseen queries enter the doorkeeper (one-shot rejected).
        let base = SHARD_ENTRIES as u64;
        for i in 0..CYCLED_QUERIES {
            let (digest, hash) = key_for(base + i);
            let _ = state.insert_inner(InsertKey::Sha256(digest), hash, 16, Arc::clone(&doc));
        }

        // Verify the filter scaled to SHARD_ENTRIES rather than clamping to 4,096.
        let filter = state.admission.as_ref().expect("filter allocated");
        assert_eq!(filter.doorkeeper_reset, SHARD_ENTRIES * 8);

        // Round 2: re-issuing the earliest queries from round 1 must hit the
        // doorkeeper and admit them rather than being forgotten by a premature
        // doorkeeper reset at 4,096 * 8 = 32,768.
        let mut admitted_round_2 = 0usize;
        for i in 0..SAMPLE {
            let (digest, hash) = key_for(base + i);
            if matches!(
                state.insert_inner(InsertKey::Sha256(digest), hash, 16, Arc::clone(&doc)),
                InsertOutcome::Admitted { .. }
            ) {
                admitted_round_2 += 1;
            }
        }
        assert_eq!(
            admitted_round_2,
            usize::try_from(SAMPLE).unwrap(),
            "expected large shard to admit repeated queries on round 2"
        );
    }
}
