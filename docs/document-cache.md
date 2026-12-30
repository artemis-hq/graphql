# Document cache

Every `Server` caches parsed and validated GraphQL documents by default, so
repeated operations skip both lexing/parsing and built-in GraphQL validation
across queries, mutations, subscriptions (`Server::subscribe`), and incremental
delivery (`Server::execute_incremental` with `@defer` / `@stream`).

The cache (`DocumentCache`) is built on the public `Instrumentation` hooks
(`wrap_parse` returning `ParseResult::Validated`, `wrap_validate` storing on
miss). Because it declares `InstrumentationPhases::PARSE | VALIDATE`, it keeps
execution, field resolution, compiled subscription plans, and incremental fast
paths free of per-field instrumentation overhead.

## Configuration

The cache is enabled on every `Server` with `DocumentCacheConfig::default()`.
Customize its bounds with `ServerBuilder::document_cache`, share a pre-created
handle with `ServerBuilder::shared_document_cache`, or turn it off with
`ServerBuilder::document_cache(None)` (leaving an uninstrumented server on its
zero-cache fast path):

```rust
use artemis_server::{DocumentCacheConfig, Server};
use artemis_test::Tester;

let server = Server::builder()
    .sdl("type Query { hello(name: String = \"world\"): String! }")
    .query("hello", |ctx| {
        let name: String = ctx.arg("name")?;
        Ok(format!("Hello, {name}!"))
    })
    .document_cache(Some(
        DocumentCacheConfig::new()
            .max_entries(512)
            .max_bytes(2 * 1024 * 1024)
            .max_document_bytes(32 * 1024),
    ))
    .build()
    .unwrap();

let tester = Tester::new(server.clone());
tester.execute_blocking("{ hello }").assert_ok();
tester.execute_blocking("{ hello }").assert_ok();

let stats = server.document_cache().unwrap().stats();
assert_eq!(stats.entries, 1);
assert_eq!(stats.misses, 1);
assert_eq!(stats.hits, 1);

// Turn caching off completely:
let uncached = Server::builder()
    .sdl("type Query { ok: Boolean! }")
    .query("ok", |_| Ok(true))
    .document_cache(None)
    .build()
    .unwrap();
assert!(uncached.document_cache().is_none());
```

Bind each `DocumentCache` instance to a single `Schema`: do not pass the same
`Arc<DocumentCache>` to two servers with different schemas.

## Memory bounds, eviction, and failure policy

| Setting | Default | Purpose |
|---|---|---|
| `max_entries` | `DEFAULT_DOCUMENT_CACHE_MAX_ENTRIES` (`1,024`) | Maximum number of cached documents across all shards. |
| `max_bytes` | `DEFAULT_DOCUMENT_CACHE_MAX_BYTES` (`4 MiB`) | Maximum total tracked source bytes across all shards. |
| `max_document_bytes` | `DEFAULT_DOCUMENT_CACHE_MAX_DOCUMENT_BYTES` (`64 KiB`) | Documents larger than this bypass the cache so one huge query cannot evict many small ones. |

- **Concurrency.** Entries are partitioned across up to 32 independent shards
  (chosen as a power of two from the configured bounds) behind per-shard
  `RwLock`s and per-shard atomic counters. Cache hits acquire only a shared
  read lock, perform zero heap allocations, and avoid dirty atomic writes once
  an entry is hot.
- **Flood resistance.** When a shard has free capacity, misses are admitted
  immediately. Once full, a TinyLFU doorkeeper Bloom filter fronting a 4-row,
  4-bit Count-Min Sketch guards a CLOCK eviction hand: one-shot junk documents
  stop at the doorkeeper without decaying resident frequencies or evicting hot
  entries, while genuinely repeated new queries age out idle entries and
  replace them. The filter is allocated the first time a shard fills and is not
  counted against `max_bytes`. Shards that saturate with up to 4,096 entries
  (including byte-bounded caches with large `max_entries`) allocate at most
  160 KiB per shard (5 MiB across 32 shards); shards that genuinely hold more
  entries scale with their resident count up to a hard cap of 131,072 entries
  (5 MiB) per shard.
- **Failures are not cached.** Parse errors, built-in validation errors, and
  documents rejected by validation hooks are never stored. This prevents
  invalid junk from consuming cache budget and prevents a request-dependent
  rejection (for example an unauthenticated caller failing an introspection
  check) from poisoning the cache for authorized callers.

## Metrics and observers

`DocumentCache::stats()`, `len()`, and `bytes()` are lock-free: they read
per-shard and per-thread-stripe atomics without acquiring any shard `RwLock`,
so polling them never contends with cache hits. Within a `stats()` snapshot, a
shard's occupancy never appears ahead of the insertion and eviction counters
that produced it. Under concurrent writes a snapshot may otherwise mix values
from slightly different moments; it is exact once the cache is quiescent.

To export metrics as events happen instead of diffing `stats()` snapshots,
attach a `DocumentCacheObserver` (re-exported from `artemis_core` and
`artemis_server`). Every method defaults to a no-op, and a cache without an
observer pays only one `Option` check per event:

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use artemis_server::{DocumentCache, DocumentCacheConfig, DocumentCacheObserver, Server};

#[derive(Default)]
struct CacheMetrics {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl DocumentCacheObserver for CacheMetrics {
    fn on_hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }
    fn on_miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }
}

let metrics = Arc::new(CacheMetrics::default());
let cache = Arc::new(DocumentCache::with_config_and_observer(
    DocumentCacheConfig::new(),
    Arc::clone(&metrics),
));
let server = Server::builder()
    .sdl("type Query { ok: Boolean! }")
    .query("ok", |_| Ok(true))
    .shared_document_cache(cache)
    .build()
    .unwrap();
assert_eq!(server.document_cache().unwrap().stats().hits, 0);
assert_eq!(metrics.hits.load(Ordering::Relaxed), 0);
```

Callbacks (`on_hit`, `on_miss`, `on_insert`, `on_evict`,
`on_reject_too_large`, `on_reject_admission`) run synchronously on the
calling thread, strictly outside every shard lock and after the cache's own
counters and occupancy are updated, so an observer may call back into the
cache (`stats()`, `peek`, even `insert` / `remove` / `clear`) without
deadlocking. When an insertion evicts residents, `on_evict` fires just before
that insertion's `on_insert`. If `on_evict` panics, `on_insert` still runs
during unwinding (a second panic from it is swallowed) and the `on_evict` panic
then reaches the caller. Explicit `remove` / `remove_by_sha256` and
`clear()` do not invoke callbacks. Use `DocumentCache::with_shared_observer`
to attach an existing `Arc<dyn DocumentCacheObserver>` without re-wrapping it.

To inspect cache hits per request inside an instrumentation hook, call `document_cache_hit() -> Option<bool>`
on `RequestEndContext`, `ExecutionInfo`, or `ExecuteContext`:

- `Some(true)` on a `DocumentCache` hit,
- `Some(false)` on a `DocumentCache` miss,
- `None` when no document cache ran for the request (caching disabled,
  pre-parsed `execute_document`, or an outer persisted-operations hook
  supplied the document before the cache ran).

## Rule for request-dependent validation hooks

Skipping validation on a cache hit is only safe for rules whose outcome depends
exclusively on `(schema, document)`. Artemis enforces this with
`Instrumentation::validation_cacheability`:

- **`ValidationCacheability::PerRequest` (the default).** Every custom
  `Instrumentation` defaults to `PerRequest`. Even on a cache hit, `PerRequest`
  hooks still run during validation (with the built-in GraphQL validator
  skipped and `ValidateContext::already_validated() == true`), so a cache hit
  can **never** let a request through that a per-request rule would reject.
- **`ValidationCacheability::DocumentOnly`.** Built-in
  `MaxDepthInstrumentation` and `MaxComplexityInstrumentation` declare
  `DocumentOnly`. Because `Server` installs its `DocumentCache` outside
  `instrumentation(...)` hooks (see
  [ring order](limits.md#composition-order-and-guarantees)), inner
  `DocumentOnly` validators run on a miss before the document is stored and
  are skipped on a hit. Override `validation_cacheability()` to return
  `ValidationCacheability::DocumentOnly` on a custom validator **only** when
  its accept/reject decision depends strictly on `(schema, document)` with no
  request data, extensions, operation name, or mutable external policy.
- **Outer validators.** Any validator registered *outside* a cache (at an
  earlier index) always runs on a hit because the cache could not observe its
  errors when storing the entry.
- **Built-in depth guard.** `ServerBuilder::max_depth` /
  `ExecutionRequest::max_depth` runs after validation regardless of whether
  validation was cached, and always runs on a hit.
- **Phase narrowing.** Instrumentations that only inspect a subset of phases
  can override `Instrumentation::phases()` (for example
  `InstrumentationPhases::VALIDATE`) so the executor keeps its fast paths for
  other phases.

```rust
use artemis_core::{
    GraphQLError, Instrumentation, NextValidate, ValidateContext, ValidateResult,
};
use artemis_parser as ast;
use artemis_server::Server;
use artemis_test::{ExpectedError, Tester};

struct Admin;

struct RequireAdminForIntrospection;

// `validation_cacheability()` defaults to `ValidationCacheability::PerRequest`,
// so this guard still runs on cache hits without any extra opt-in.
impl Instrumentation for RequireAdminForIntrospection {
    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        let mut res = next.run(ctx);
        let asks_introspection = ctx.document.definitions.iter().any(|def| {
            matches!(def, ast::Definition::Operation(op) if op.selection_set.selections.iter().any(|s| {
                matches!(s, ast::Selection::Field(f) if matches!(f.name.as_str(), "__schema" | "__type"))
            }))
        });
        if asks_introspection && ctx.data.get::<Admin>().is_none() {
            res.errors.push(GraphQLError::new("introspection requires admin"));
        }
        res
    }
}

let server = Server::builder()
    .sdl("type Query { ok: Boolean! }")
    .query("ok", |_| Ok(true))
    .instrumentation(RequireAdminForIntrospection)
    .build()
    .unwrap();
let tester = Tester::new(server.clone());

// Authenticated request succeeds and populates the document cache:
tester
    .query("{ __schema { queryType { name } } }")
    .data(Admin)
    .execute_blocking()
    .assert_ok();
assert_eq!(server.document_cache().unwrap().len(), 1);

// Unauthenticated request hits the cache (skipping parse & built-in validation)
// yet is still rejected by `RequireAdminForIntrospection`:
tester
    .execute_blocking("{ __schema { queryType { name } } }")
    .assert_request_error()
    .assert_error(ExpectedError::message("introspection requires admin"));
assert_eq!(server.document_cache().unwrap().stats().hits, 1);
```

## Keying by SHA-256 (persisted operations / APQ)

In addition to source-text lookups (`get`, `insert`, `peek`, `remove`),
`DocumentCache` supports caller-supplied 32-byte SHA-256 keys sharing the same
memory bounds and eviction policy:

- `DocumentCache::get_by_sha256(&[u8; 32])` and `peek_by_sha256(&[u8; 32])`
- `DocumentCache::insert_by_sha256([u8; 32], source_bytes, Arc<Document>)`
- `DocumentCache::remove_by_sha256(&[u8; 32])`
- `DocumentKey::from_sha256_hex(&str)` / `sha256::decode_hex(&str)` and
  `get_by_key` / `insert_by_key`

Persisted-operations and APQ extensions can obtain the server's cache via
`ServerBuilder::shared_document_cache` (or `Server::document_cache`) and serve
validated `Arc<ast::Document>`s directly from `wrap_parse` via
`ParseResult::Validated`.
