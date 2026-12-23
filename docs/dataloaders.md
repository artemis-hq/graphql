# Dataloaders

`artemis-dataloader` batches and caches loads. It is a standalone,
runtime-agnostic crate (std only) with explicit dispatch and no timers. A
`DataLoader` queues keys until something calls `dispatch()`. Inside a
server, the executor calls it whenever the current level of resolvers has
yielded, so an N+1 query becomes one batch per level.

## Registering a loader

Implement `BatchLoader` and register it once. Every request scope gets fresh
loaders (`DataLoader` instances), so caches and batches are never shared between
requests:

```rust
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_dataloader::BatchLoader;
use artemis_server::{Server, Value};
use artemis_test::Tester;

#[derive(Clone)]
struct AuthorLoader(Arc<AtomicUsize>);

impl BatchLoader for AuthorLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(&self, ids: &[i64]) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst); // count batches
        std::future::ready(Ok(ids.iter().map(|&id| (id, format!("Author {id}"))).collect()))
    }
}

let batches = Arc::new(AtomicUsize::new(0));
let server = Server::builder()
    .sdl(r#"
        type Query { books: [Book!]! }
        type Book { title: String! author: String! }
    "#)
    .loader(AuthorLoader(Arc::clone(&batches)))
    .query("books", |_| {
        Ok((1..=4_i64)
            .map(|i| Value::object([("title", Value::from(format!("Book {i}"))), ("authorId", Value::Int(i % 2))]))
            .collect::<Vec<_>>())
    })
    .resolver("Book", "author", |ctx| {
        let loader = ctx.loader::<AuthorLoader>()?;
        let id = ctx.parent_field::<i64>("authorId")?;
        Ok(async move { Ok(loader.load(id).await?.unwrap_or_default()) })
    })
    .build()
    .unwrap();

Tester::new(server).execute_blocking("{ books { author } }").assert_ok();
// Four books, two distinct authors: one batch.
assert_eq!(batches.load(Ordering::SeqCst), 1);
```

- `loader` registers a cloneable batch loader. `loader_with_config`
  also sets a `LoaderConfig` (maximum batch size, caching). `loader_factory` and
  `loader_factory_named` take a factory. `loader_factory_with_data` builds the loader
  from request data, for example the caller's credentials, and
  `loader_factory_with_context` from request and application data
  (`LoaderContext`). Both have a `loader_factory_named_with_*` form.
- `ctx.loader::<L>()` gets this request scope's loader.
- `entity_loader::<L>("Product", "sku")` serves federation `_entities`
  through a loader by naming the `@key` field (with `entity_loader_with_key`
  for compound keys or custom projections), so `_entities` and ordinary
  fields that load the same keys share one batch and cache (see
  [federation](federation.md)).

## Using the crate on its own

Without a server, you call `dispatch` yourself. Nothing is loaded until
then:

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
let a = loader.load(3);
let b = loader.load(4);
let both = async { (a.await, b.await) };
let dispatch = async {
    loader.dispatch().await;
};
let ((a, b), ()) = artemis_test::block_on(async { futures_join(both, dispatch).await });
assert_eq!((a.unwrap(), b.unwrap()), (Some(9), Some(16)));

// A minimal join of two futures (any executor's `join` works too).
async fn futures_join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    let (mut ra, mut rb) = (None, None);
    std::future::poll_fn(|cx| {
        if ra.is_none() {
            if let std::task::Poll::Ready(v) = a.as_mut().poll(cx) { ra = Some(v); }
        }
        if rb.is_none() {
            if let std::task::Poll::Ready(v) = b.as_mut().poll(cx) { rb = Some(v); }
        }
        if ra.is_some() && rb.is_some() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
    })
    .await;
    (ra.unwrap(), rb.unwrap())
}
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
