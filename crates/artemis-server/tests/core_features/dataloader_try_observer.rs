//! Integration tests for `TryBatchLoader`, `LoaderObserver`,
//! `ServerBuilder::loader_observer_factory`, and `BatchLoader::default_config`
//! in `artemis-server`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use artemis_dataloader::{
    BatchEndEvent, BatchLoader, BatchStartEvent, DataLoader, LoaderConfig, LoaderObserver,
    TryBatchLoader, TryLoader, TryPositional, TryPositionalBatchLoader,
};
use artemis_server::{Error, Request, Server, Value, stream};

use crate::common::{data, run};

#[derive(Debug, Clone, PartialEq, Eq)]
struct SpanRecord {
    loader_name: String,
    key_count: usize,
    chunk_index: usize,
    chunk_count: usize,
    ok_count: usize,
    missing_count: usize,
    err_count: usize,
    batch_failed: bool,
}

#[derive(Clone, Default)]
struct SpanRecorder {
    spans: Arc<Mutex<Vec<SpanRecord>>>,
}

impl SpanRecorder {
    fn spans(&self) -> Vec<SpanRecord> {
        self.spans.lock().unwrap().clone()
    }
}

impl LoaderObserver for SpanRecorder {
    fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
        self.spans.lock().unwrap().push(SpanRecord {
            loader_name: event.loader_name.to_owned(),
            key_count: event.key_count,
            chunk_index: event.chunk_index,
            chunk_count: event.chunk_count,
            ok_count: event.ok_count,
            missing_count: event.missing_count,
            err_count: event.err_count,
            batch_failed: event.batch_failed,
        });
    }
}

#[derive(Clone, Debug)]
struct BackendErr(&'static str);

impl From<BackendErr> for Error {
    fn from(err: BackendErr) -> Self {
        Error::new(err.0)
    }
}

#[derive(Clone, Default)]
struct InventoryLoader {
    batches: Arc<Mutex<Vec<Vec<i64>>>>,
    recover: Arc<AtomicBool>,
}

impl TryBatchLoader for InventoryLoader {
    type Key = i64;
    type Value = String;
    type Error = BackendErr;

    fn load_batch_try(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Result<String, BackendErr>>, BackendErr>> + Send
    {
        self.batches.lock().unwrap().push(keys.to_vec());
        let recover = self.recover.load(Ordering::SeqCst);
        let mut map = HashMap::new();
        for &k in keys {
            match k {
                1 => {
                    map.insert(k, Ok("in-stock".to_owned()));
                }
                2 => {
                    if recover {
                        map.insert(k, Ok("restocked".to_owned()));
                    } else {
                        map.insert(k, Err(BackendErr("inventory backend timeout")));
                    }
                }
                3 => {} // missing -> Ok(None)
                _ => {
                    map.insert(k, Ok(format!("item-{k}")));
                }
            }
        }
        std::future::ready(Ok(map))
    }

    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new().cache_errors(false)
    }
}

#[test]
fn server_try_loader_partial_failures_and_error_caching() {
    let backend = InventoryLoader::default();
    let observer = SpanRecorder::default();

    let server = Server::builder()
        .sdl(
            r"
            type Query {
                products(ids: [Int!]!): [Product!]!
                refetch(id: Int!): String
            }
            type Product {
                id: Int!
                status: String
                retryStatus: String
            }
            ",
        )
        .loader_try(backend.clone())
        .loader_try_factory_named_with_context("named-inv", |_ctx| InventoryLoader::default())
        .loader_observer(observer.clone())
        .query("products", |ctx| {
            let ids: Vec<i64> = ctx.arg("ids")?;
            Ok(ids
                .into_iter()
                .map(|id| Value::object([("id", Value::Int(id))]))
                .collect::<Vec<_>>())
        })
        .query("refetch", |ctx| {
            let loader = ctx.loader_try_named::<InventoryLoader>("named-inv")?;
            let id: i64 = ctx.arg("id")?;
            Ok(async move { Ok(loader.load(id).await?) })
        })
        .resolver("Product", "status", |ctx| {
            let loader = ctx.loader_try::<InventoryLoader>()?;
            let id: i64 = ctx.parent_field("id")?;
            Ok(async move { Ok(loader.load(id).await?) })
        })
        .resolver("Product", "retryStatus", |ctx| {
            // Also verify direct `Ctx::loader::<TryLoader<L>>` lookup compatibility.
            let loader = ctx.loader::<TryLoader<InventoryLoader>>()?;
            let id: i64 = ctx.parent_field("id")?;
            Ok(async move { Ok(loader.load(id).await?) })
        })
        .build()
        .expect("builds");

    let resp = run(
        &server,
        Request::new("{ products(ids: [1, 2, 3]) { id status } refetch(id: 1) }"),
    );
    let data_json = resp.data.as_ref().expect("data present").to_json_string();
    assert_eq!(
        data_json,
        r#"{"products":[{"id":1,"status":"in-stock"},{"id":2,"status":null},{"id":3,"status":null}],"refetch":"in-stock"}"#
    );
    assert_eq!(resp.errors.len(), 1);
    assert!(
        resp.errors[0].message.contains("inventory backend timeout"),
        "{:?}",
        resp.errors
    );

    let spans = observer.spans();
    assert_eq!(spans.len(), 2);
    let inv = spans
        .iter()
        .find(|s| s.loader_name.contains("InventoryLoader"))
        .expect("typed inventory span");
    assert_eq!(
        (
            inv.key_count,
            inv.ok_count,
            inv.missing_count,
            inv.err_count,
            inv.batch_failed
        ),
        (3, 1, 1, 1, false)
    );
    let named = spans
        .iter()
        .find(|s| s.loader_name == "named-inv")
        .expect("named inventory span");
    assert_eq!((named.key_count, named.ok_count), (1, 1));
}

#[test]
fn server_try_loader_entity_ctx_and_with_config_override() {
    let backend = InventoryLoader::default();
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ok: Boolean }
            type Item @key(fields: "id") { id: Int! status: String }
            "#,
        )
        .loader_try_with_config(backend.clone(), LoaderConfig::new().cache_errors(true))
        .query("ok", |_| Ok(true))
        .entity("Item", |ctx, rep| {
            let loader = ctx.loader_try::<InventoryLoader>()?;
            let id = rep.get("id").and_then(Value::as_i64).unwrap_or_default();
            Ok(async move {
                let status = loader.load(id).await?;
                Ok(Value::object([
                    ("id", Value::Int(id)),
                    ("status", status.map_or(Value::Null, Value::from)),
                ]))
            })
        })
        .build()
        .expect("builds");

    let resp = run(
        &server,
        Request::new(
            "query($r: [_Any!]!) { _entities(representations: $r) { ... on Item { id status } } }",
        )
        .variable(
            "r",
            Value::List(vec![
                Value::object([("__typename", Value::from("Item")), ("id", Value::Int(1))]),
                Value::object([("__typename", Value::from("Item")), ("id", Value::Int(2))]),
            ]),
        ),
    );
    assert_eq!(resp.errors.len(), 1);
    assert!(
        resp.data
            .as_ref()
            .unwrap()
            .to_json_string()
            .contains(r#"{"id":1,"status":"in-stock"}"#)
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn server_observer_global_and_per_request_factory_with_dedup_and_default_config() {
    #[derive(Clone, Default)]
    struct ChunkedLoader {
        batches: Arc<Mutex<Vec<Vec<i64>>>>,
    }
    impl BatchLoader for ChunkedLoader {
        type Key = i64;
        type Value = i64;
        type Error = std::convert::Infallible;
        fn load_batch(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
            self.batches.lock().unwrap().push(keys.to_vec());
            std::future::ready(Ok(keys.iter().map(|&k| (k, k * 10)).collect()))
        }
        fn default_config(&self) -> LoaderConfig {
            LoaderConfig::new().max_batch_size(2)
        }
    }

    struct OrderObs {
        name: &'static str,
        log: Arc<Mutex<Vec<&'static str>>>,
    }
    impl LoaderObserver for OrderObs {
        fn on_batch_start(&self, _event: &BatchStartEvent<'_>) {
            self.log.lock().unwrap().push(self.name);
        }
    }

    let global_a = SpanRecorder::default();
    let order_log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let chunked = ChunkedLoader::default();

    let server = Server::builder()
        .sdl(
            r"
            type Query { values(ids: [Int!]!): [Int!]! }
            type Subscription { tick: Int! }
            ",
        )
        .incremental_delivery(true)
        .loader(chunked.clone())
        .loader_factory_named_with_context("custom-factory", |ctx| {
            // Manually attaching ctx.loader_observer() must NOT double-fire!
            let dl = DataLoader::with_config(ChunkedLoader::default(), LoaderConfig::new())
                .with_name("custom-factory");
            if let Some(obs) = ctx.loader_observer() {
                dl.with_observer(obs)
            } else {
                dl
            }
        })
        .loader_observer(global_a.clone())
        .loader_observer(OrderObs {
            name: "global-b",
            log: Arc::clone(&order_log),
        })
        .loader_observer_factory(|ctx| ctx.data_arc::<SpanRecorder>())
        .query("values", |ctx| {
            let loader = ctx.loader::<ChunkedLoader>()?;
            let ids: Vec<i64> = ctx.arg("ids")?;
            Ok(async move {
                let res = loader.load_many_ordered(ids).await?;
                Ok(res
                    .into_iter()
                    .map(Option::unwrap_or_default)
                    .collect::<Vec<_>>())
            })
        })
        .subscription("tick", |_| Ok(stream::iter([1_i64, 2_i64])))
        .subscription_event("tick", |ctx| {
            let loader = ctx.loader::<ChunkedLoader>()?;
            let v = ctx.parent_value().as_i64().unwrap_or_default();
            Ok(async move { Ok(loader.load(v).await?.unwrap_or_default()) })
        })
        .build()
        .expect("builds");

    // Request 1 WITH per-request probe.
    let req_probe = Arc::new(SpanRecorder::default());
    let json = data(
        &server,
        Request::new("{ values(ids: [1, 2, 3, 4, 5]) }").data_arc(Arc::clone(&req_probe)),
    );
    assert_eq!(json, r#"{"values":[10,20,30,40,50]}"#);
    // default_config().max_batch_size(2) chunked 5 keys into 3 chunks!
    assert_eq!(chunked.batches.lock().unwrap().len(), 3);
    assert_eq!(global_a.spans().len(), 3);
    assert_eq!(req_probe.spans().len(), 3);
    assert_eq!(order_log.lock().unwrap().len(), 3);

    // Request 2 WITHOUT per-request probe: req_probe stays untouched.
    let json2 = data(&server, Request::new("{ values(ids: [6, 7]) }"));
    assert_eq!(json2, r#"{"values":[60,70]}"#);
    assert_eq!(req_probe.spans().len(), 3);
    assert_eq!(global_a.spans().len(), 4);

    // Subscription evaluates observer factory per event scope.
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let sub_probe = Arc::new(SpanRecorder::default());
    rt.block_on(async {
        let mut events = server
            .subscribe(Request::new("subscription { tick }").data_arc(Arc::clone(&sub_probe)))
            .await
            .expect("subscribed");
        assert_eq!(
            events.next().await.unwrap().to_json_string(),
            r#"{"data":{"tick":10}}"#
        );
        assert_eq!(
            events.next().await.unwrap().to_json_string(),
            r#"{"data":{"tick":20}}"#
        );
        assert!(events.next().await.is_none());
    });
    assert_eq!(sub_probe.spans().len(), 2);

    // Incremental delivery (@defer) shares the request's observer scope.
    let inc_probe = Arc::new(SpanRecorder::default());
    rt.block_on(async {
        let mut inc = server
            .execute_incremental(
                Request::new("{ values(ids: [1, 2]) ... @defer { more: values(ids: [3, 4]) } }")
                    .data_arc(Arc::clone(&inc_probe)),
            )
            .await
            .expect("incremental");
        while inc.next().await.is_some() {}
    });
    assert_eq!(inc_probe.spans().len(), 2);
}

#[test]
fn server_default_config_loader_with_config_overrides_and_dedup_factory_observer() {
    #[derive(Clone, Default)]
    struct MaxTwoLoader {
        batches: Arc<Mutex<Vec<Vec<i64>>>>,
    }
    impl BatchLoader for MaxTwoLoader {
        type Key = i64;
        type Value = i64;
        type Error = std::convert::Infallible;
        fn load_batch(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
            self.batches.lock().unwrap().push(keys.to_vec());
            std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
        }
        fn default_config(&self) -> LoaderConfig {
            LoaderConfig::new().max_batch_size(2)
        }
    }

    let backend = MaxTwoLoader::default();
    let probe = SpanRecorder::default();
    let server = Server::builder()
        .sdl("type Query { values(ids: [Int!]!): [Int!]! }")
        .loader_with_config(backend.clone(), LoaderConfig::new().max_batch_size(10))
        .loader_observer(probe.clone())
        .query("values", |ctx| {
            let loader = ctx.loader::<MaxTwoLoader>()?;
            let ids: Vec<i64> = ctx.arg("ids")?;
            Ok(async move {
                Ok(loader
                    .load_many_ordered(ids)
                    .await?
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>())
            })
        })
        .build()
        .expect("builds");

    assert_eq!(
        data(&server, Request::new("{ values(ids: [1, 2, 3, 4, 5]) }")),
        r#"{"values":[1,2,3,4,5]}"#
    );
    // Explicit loader_with_config overrode default_config()'s max_batch_size(2).
    assert_eq!(backend.batches.lock().unwrap().len(), 1);
    assert_eq!(probe.spans().len(), 1);

    // Manually attaching ctx.loader_observer() inside a factory must NOT double-fire.
    let dedup_probe = Arc::new(SpanRecorder::default());
    let server2 = Server::builder()
        .sdl("type Query { one: Int! }")
        .loader_factory_with_context(|ctx| {
            let dl = DataLoader::new(MaxTwoLoader::default()).with_name("manual-obs");
            if let Some(obs) = ctx.loader_observer() {
                dl.with_observer(obs)
            } else {
                dl
            }
        })
        .loader_observer(Arc::clone(&dedup_probe))
        .query("one", |ctx| {
            let loader = ctx.loader::<MaxTwoLoader>()?;
            Ok(async move { Ok(loader.load(7).await?.unwrap_or_default()) })
        })
        .build()
        .expect("builds");
    assert_eq!(data(&server2, Request::new("{ one }")), r#"{"one":7}"#);
    assert_eq!(dedup_probe.spans().len(), 1);
    assert_eq!(dedup_probe.spans()[0].loader_name, "manual-obs");
}

#[derive(Clone)]
struct EchoLoader;

impl BatchLoader for EchoLoader {
    type Key = i64;
    type Value = i64;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
        std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
    }
}

/// A factory may hand out clones of a loader that outlives the request. Each
/// request's probe must see that request's batches only, under the registered
/// name, and must be released with the request.
#[test]
fn server_per_request_observer_is_scoped_on_a_shared_named_loader() {
    let shared = DataLoader::with_config(EchoLoader, LoaderConfig::new().caching(false));
    let server = Server::builder()
        .sdl("type Query { echo(id: Int!): Int! }")
        .loader_factory_named("users", move || shared.clone())
        .loader_observer_factory(|ctx| ctx.data_arc::<SpanRecorder>())
        .query("echo", |ctx| {
            let loader = ctx.loader_named::<EchoLoader>("users")?;
            let id: i64 = ctx.arg("id")?;
            Ok(async move { Ok(loader.load(id).await?.unwrap_or_default()) })
        })
        .build()
        .expect("builds");

    let probes = [(); 2].map(|()| Arc::new(SpanRecorder::default()));
    for probe in &probes {
        let json = data(
            &server,
            Request::new("{ echo(id: 7) }").data_arc(Arc::clone(probe)),
        );
        assert_eq!(json, r#"{"echo":7}"#);
    }
    for probe in &probes {
        let spans = probe.spans();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].loader_name, "users");
        assert_eq!(Arc::strong_count(probe), 1);
    }
}

/// One observer registered globally, returned again by the per-request factory,
/// and attached by hand next to a loader's own observer still fires once.
#[test]
fn server_observer_registered_through_several_paths_fires_once() {
    let [global, other, own] = [(); 3].map(|()| Arc::new(SpanRecorder::default()));
    let (from_factory, on_loader) = (Arc::clone(&global), Arc::clone(&own));
    let server = Server::builder()
        .sdl("type Query { one: Int! }")
        .loader_factory_with_context(move |ctx| {
            let dl = DataLoader::new(EchoLoader).with_observer(Arc::clone(&on_loader));
            match ctx.loader_observer() {
                Some(obs) => dl.add_observer(obs),
                None => dl,
            }
        })
        .loader_observer(Arc::clone(&global))
        .loader_observer(Arc::clone(&other))
        .loader_observer(Arc::clone(&global))
        .loader_observer_factory(move |_| Some(Arc::clone(&from_factory)))
        .query("one", |ctx| {
            let loader = ctx.loader::<EchoLoader>()?;
            Ok(async move { Ok(loader.load(1).await?.unwrap_or_default()) })
        })
        .build()
        .expect("builds");

    assert_eq!(data(&server, Request::new("{ one }")), r#"{"one":1}"#);
    assert_eq!(
        [&global, &other, &own].map(|obs| obs.spans().len()),
        [1, 1, 1]
    );
}

/// An observer the factory attaches directly (not via `ctx.loader_observer()`)
/// is recognised among several server observers, and is told the registered name
/// even when the server has no observer.
#[test]
fn server_loader_with_its_own_observer_fires_once_under_the_registered_name() {
    for server_observers in 0..3 {
        let [shared, other] = [(); 2].map(|()| Arc::new(SpanRecorder::default()));
        let on_loader = Arc::clone(&shared);
        let mut builder = Server::builder()
            .sdl("type Query { one: Int! }")
            .loader_factory_named("users", move || {
                DataLoader::new(EchoLoader).with_observer(Arc::clone(&on_loader))
            })
            .query("one", |ctx| {
                let loader = ctx.loader_named::<EchoLoader>("users")?;
                Ok(async move { Ok(loader.load(1).await?.unwrap_or_default()) })
            });
        for observer in [&shared, &other].into_iter().take(server_observers) {
            builder = builder.loader_observer(Arc::clone(observer));
        }
        let server = builder.build().expect("builds");

        assert_eq!(data(&server, Request::new("{ one }")), r#"{"one":1}"#);
        let spans = shared.spans();
        assert_eq!(spans.len(), 1, "{server_observers} server observers");
        assert_eq!(spans[0].loader_name, "users");
        assert_eq!(other.spans().len(), usize::from(server_observers == 2));
    }
}

/// `entity_loader` over a per-key fallible loader fails only the entities whose
/// key failed, as a hand-written `entity` resolver would, still in one batch.
#[test]
#[allow(clippy::too_many_lines)]
fn entity_loader_isolates_per_key_errors() {
    fn hydrate(id: i64) -> Option<Result<Value, BackendErr>> {
        match id {
            2 => Some(Err(BackendErr("inventory backend timeout"))),
            3 => None,
            _ => Some(Ok(Value::object([("id", Value::Int(id))]))),
        }
    }

    #[derive(Clone, Default)]
    struct Keyed(Arc<Mutex<Vec<Vec<i64>>>>);
    impl TryBatchLoader for Keyed {
        type Key = i64;
        type Value = Value;
        type Error = BackendErr;
        fn load_batch_try(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, Result<Value, BackendErr>>, BackendErr>> + Send
        {
            self.0.lock().unwrap().push(keys.to_vec());
            std::future::ready(Ok(keys
                .iter()
                .filter_map(|&k| Some((k, hydrate(k)?)))
                .collect()))
        }
    }

    #[derive(Clone, Default)]
    struct Aligned(Arc<Mutex<Vec<Vec<i64>>>>);
    impl TryPositionalBatchLoader for Aligned {
        type Key = i64;
        type Value = Value;
        type Error = BackendErr;
        fn load_batch_try_positional(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<Vec<Option<Result<Value, BackendErr>>>, BackendErr>> + Send
        {
            self.0.lock().unwrap().push(keys.to_vec());
            std::future::ready(Ok(keys.iter().map(|&k| hydrate(k)).collect()))
        }
    }

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean }
        type Item @key(fields: "id") { id: Int! }
    "#;
    let builder = || {
        Server::builder()
            .sdl(sdl)
            .transform_field_error(|err, _origin| err.message.push_str(" (hooked)"))
            .query("ok", |_| Ok(true))
    };
    let (keyed, aligned) = (Keyed::default(), Aligned::default());
    let servers = [
        builder()
            .loader_try(keyed.clone())
            .entity_loader::<TryLoader<Keyed>>("Item", "id")
            .build()
            .expect("builds"),
        builder()
            .loader(TryPositional(aligned.clone()))
            .entity_loader::<TryPositional<Aligned>>("Item", "id")
            .build()
            .expect("builds"),
    ];

    for (server, batches) in servers.iter().zip([&keyed.0, &aligned.0]) {
        let item = |id| Value::object([("__typename", Value::from("Item")), ("id", id)]);
        let resp = run(
            server,
            Request::new(
                "query($r: [_Any!]!) { _entities(representations: $r) { ... on Item { id } } }",
            )
            .variable(
                "r",
                Value::List(vec![
                    item(Value::Int(1)),
                    item(Value::Int(2)),
                    item(Value::Int(3)),
                    item(Value::from("not an int")),
                    item(Value::Int(4)),
                    item(Value::Int(1)),
                ]),
            ),
        );
        assert_eq!(
            resp.data.unwrap().to_json_string(),
            r#"{"_entities":[{"id":1},null,null,null,{"id":4},{"id":1}]}"#
        );
        let errors: Vec<_> = resp
            .errors
            .iter()
            .map(|e| (e.message.as_str(), e.path[1].to_string()))
            .collect();
        assert_eq!(
            errors,
            [
                ("inventory backend timeout (hooked)", "1".to_owned()),
                (
                    "representation of Item does not contain its key fields (hooked)",
                    "3".to_owned()
                ),
            ]
        );
        assert_eq!(*batches.lock().unwrap(), [[1, 2, 3, 4]]);
    }
}
