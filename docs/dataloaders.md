# Dataloaders

`artemis-dataloader` batches and caches loads. It is a standalone,
runtime-agnostic crate (std only) with explicit dispatch and no timers. A
`DataLoader` queues keys until something calls `dispatch()`. Inside a
server, the executor calls it whenever the current level of resolvers has
yielded, so an N+1 query becomes one batch per level.

## You need

```toml
[dependencies]
artemis-dataloader = "0.2.0"
artemis-server = "0.2.0"         # omit when using artemis-dataloader standalone
artemis-schema-first = "0.2.0"   # for #[derive(SimpleObject)]
```

## Registering a loader

Implement `BatchLoader` and register it once. Every request scope gets fresh
loaders (`DataLoader` instances), so caches and batches are never shared between
requests:

```rust
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_dataloader::BatchLoader;
use artemis_schema_first::SimpleObject;
use artemis_server::Server;
use artemis_test::Tester;

#[derive(SimpleObject)]
struct Book {
    title: String,
    #[graphql(skip)]
    author_id: i64,
}

#[derive(Clone)]
struct AuthorLoader {
    batches: Arc<AtomicUsize>,
    authors: Arc<HashMap<i64, String>>,
}

impl BatchLoader for AuthorLoader {
    type Key = i64;
    type Value = String;
    type Error = Infallible;

    async fn load_batch(&self, ids: &[i64]) -> Result<HashMap<i64, String>, Self::Error> {
        self.batches.fetch_add(1, Ordering::SeqCst); // count batches
        Ok(ids
            .iter()
            .filter_map(|id| Some((*id, self.authors.get(id)?.clone())))
            .collect())
    }
}

let batches = Arc::new(AtomicUsize::new(0));
let authors = Arc::new(HashMap::from([(0, "Ada".into()), (1, "Grace".into())]));
let server = Server::builder()
    .sdl(r#"
        type Query { books: [Book!]! }
        type Book { title: String! author: String! }
    "#)
    .loader(AuthorLoader {
        batches: Arc::clone(&batches),
        authors,
    })
    .query("books", |_| {
        Ok((1..=4_i64)
            .map(|i| Book {
                title: format!("Book {i}"),
                author_id: i % 2,
            })
            .collect::<Vec<_>>())
    })
    .resolver("Book", "author", |ctx| {
        let loader = ctx.loader::<AuthorLoader>()?;
        let id = ctx.parent::<Book>()?.author_id;
        Ok(async move { Ok(loader.load(id).await?.unwrap_or_default()) })
    })
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking("{ books { title author } }")
    .assert_ok()
    .assert_data(
        r#"{"books":[{"title":"Book 1","author":"Grace"},{"title":"Book 2","author":"Ada"},{"title":"Book 3","author":"Grace"},{"title":"Book 4","author":"Ada"}]}"#,
    );
// Four books, two distinct authors: one batch.
assert_eq!(batches.load(Ordering::SeqCst), 1);
```

- `loader` registers a cloneable batch loader. `loader_with_config`
  also sets a `LoaderConfig`. `loader_factory` and
  `loader_factory_named` take a factory. `loader_factory_with_data` builds the loader
  from request data, for example the caller's credentials, and
  `loader_factory_with_context` from request and application data
  (`LoaderContext`). Both have a `loader_factory_named_with_*` form.
- `ctx.loader::<L>()` gets this request scope's loader (and `ctx.loader_named::<L>(name)` gets a named loader).
- `entity_loader::<L>("Product", "sku")` serves federation `_entities`
  through a loader by naming the `@key` field (with `entity_loader_with_key`
  for compound keys or custom projections), so `_entities` and ordinary
  fields that load the same keys share one batch and cache (see
  [federation](federation.md)).

## Which loader trait?

| Trait | Batch return type | Construct / register | Context lookup |
|---|---|---|---|
| `BatchLoader` | `Result<HashMap<K, V>, E>` | `DataLoader::new` / `ServerBuilder::loader*` | `ctx.loader::<L>()` |
| `PositionalBatchLoader` | `Result<Vec<Option<V>>, E>` (1:1 with `keys`, no `HashMap` or key hashing) | `DataLoader::from_positional` (`Positional<L>`) / `ServerBuilder::loader(Positional(l))` or `loader_factory` | `ctx.loader::<Positional<L>>()` |
| `TryBatchLoader` | `Result<HashMap<K, Result<V, E>>, E>` (per-key failures) | `DataLoader::from_try` (`TryLoader<L>`) / `ServerBuilder::loader_try`, `loader_try_with_config`, `loader_try_factory_with_context`, `loader_try_factory_named_with_context` | `ctx.loader_try::<L>()`, `ctx.loader_try_named::<L>(name)` |
| `TryPositionalBatchLoader` | `Result<Vec<Option<Result<V, E>>>, E>` (1:1 positional + per-key failures) | `DataLoader::from_try_positional` (`TryPositional<L>`) / `ServerBuilder::loader(TryPositional(l))` or `loader_factory` | `ctx.loader::<TryPositional<L>>()` |

## Configuration (`LoaderConfig`)

| Field | Default | Effect |
|---|---|---|
| `caching` | `true` | Per-request memoization across dispatches |
| `deduplicate` | `true` | Deduplicate identical keys within the same pending batch even when `caching` is `false` (builder method `.deduplication(bool)`) |
| `max_batch_size` | `None` | Upper bound on keys per batch call; larger batches split into concurrent chunks (`0` clamps to `1`) |
| `cache_errors` | `false` | Cache failed loads for the request when `caching` is `true` |

Override `BatchLoader::default_config(&self)` (available on all four loader
traits) to set a loader's default `LoaderConfig` used by `DataLoader::new` /
`ServerBuilder::loader`. Passing an explicit config (`DataLoader::with_config`,
`ServerBuilder::loader_with_config`, `loader_try_with_config`) always overrides
it.

## Error semantics

- **Whole-batch failure**: returning `Err(e)` from `load_batch` or
  `load_batch_positional` (or an outer `Err(e)` from `load_batch_try*`) fails
  every key in that batch or chunk with `Err(e)`. With `cache_errors: false`
  (the default), failed keys are not retained in the cache so later loads retry;
  with `cache_errors: true`, the error is cached for the rest of the request.
- **Per-key failure**: returning `Ok(...)` with a per-key `Err(e)` from
  `TryBatchLoader` or `TryPositionalBatchLoader` fails only that key while
  sibling keys succeed (`Ok(Some(v))` or `Ok(None)`). Each key obeys
  `cache_errors` independently. Federation `entity_loader` with `TryLoader` or
  `TryPositional` fails only the affected entity representations rather than
  the whole `_entities` batch.

## Observing batches (`LoaderObserver`)

Implement `LoaderObserver` (`on_batch_start(&BatchStartEvent<'_>)` and
`on_batch_end(&BatchEndEvent<'_>)`) to record batch counts, chunking, elapsed
duration, and per-chunk outcome counts (`ok_count`, `missing_count`,
`err_count`, `batch_failed`). When no observer is attached, dispatch performs
zero clock reads and zero counting work.

- `ServerBuilder::loader_observer(observer)` attaches a global observer to
  every server-registered loader (multiple calls compose in registration order).
- `ServerBuilder::loader_observer_factory(|ctx: LoaderContext<'_>| ...)` runs
  once per request scope and returns `Option<O>`; returning `None` skips
  observation for that request with zero overhead.

Callbacks always run outside internal loader locks. `on_batch_end` is not
guaranteed if a dispatch future is cancelled or panics mid-flight, so do not
rely on start/end pairing for in-flight gauges.

## Chained dispatch and `CompositeDispatcher`

- **Chained and re-entrant dispatch**: a `load_batch` implementation may
  enqueue and `.await` loads on another loader in the same `LoaderRegistry` /
  request scope, or on an uncached key of the same `DataLoader`. The registry
  and executor drive downstream waves automatically while sibling chunks settle.
  Key dependencies must be acyclic (awaiting a key already in flight deadlocks),
  and loaders holding a handle to themselves or their registry should store a
  `Weak` reference to avoid `Arc` cycles.
- **`CompositeDispatcher`**: `artemis_server::CompositeDispatcher` combines two
  `BatchDispatcher`s so both dispatch concurrently in the same executor wave.
  `Request::dispatcher` and `Request::loader_registry` use it to compose
  attached dispatchers with server-registered loaders.

## Using the crate on its own

Without a server, use `DataLoader::run_with_dispatch` (or
`LoaderRegistry::run_with_dispatch`) to drive batches automatically, or call
`dispatch()` directly:

```rust
use std::collections::HashMap;
use std::future::Future;

use artemis_dataloader::{BatchLoader, DataLoader};

struct Squares;

impl BatchLoader for Squares {
    type Key = u64;
    type Value = u64;
    type Error = std::convert::Infallible;

    fn load_batch(&self, keys: &[u64]) -> impl Future<Output = Result<HashMap<u64, u64>, Self::Error>> + Send {
        std::future::ready(Ok(keys.iter().map(|&k| (k, k * k)).collect()))
    }
}

let loader = DataLoader::new(Squares);
let (a, b) = artemis_test::block_on(loader.run_with_dispatch(async {
    tokio::join!(loader.load(3), loader.load(4))
}));
assert_eq!((a.unwrap(), b.unwrap()), (Some(9), Some(16)));
```

The crate docs of `artemis-dataloader` cover priming, clearing, `load_many`,
`dispatch_all`, and the standalone `LoaderRegistry`. The batch, key-cache,
chunked-dispatch, and waiter lifecycles live in `artemis-dataloader`'s internal
`lifecycle` module and TLA+ `spec/` directory (model-checked, see
[specs](specs.md)).

## A known sharp edge

A `DataLoader` that is neither in the request scope nor attached to the
request is never dispatched by the executor, so a load on it waits forever.
Get loaders with `ctx.loader`, or put them in a `LoaderRegistry` attached with
`Request::loader_registry` (any other `BatchDispatcher` goes through
`Request::dispatcher`). Attached dispatchers run in the same waves as the
server's own loaders. In a subscription they are shared by every event, caches
included, while the server's loaders are fresh for each event. This is documented
behaviour (`ProbeForeignLoaderStuck` in `artemis-server`'s specs). It is not
treated as a bug.
