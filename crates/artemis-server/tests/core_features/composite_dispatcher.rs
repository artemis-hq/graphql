//! Integration tests for request-context-aware dataloader factories,
//! scope-level lazy initialization with registration-order wiring, and
//! [`Request::dispatcher`] / [`Request::loader_registry`] composition.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use artemis_core::{
    BatchDispatcher, BoxFuture, FieldWrapContext, FieldWrapper, Instrumentation, NextField,
    ResolveFuture,
};
use artemis_dataloader::{BatchLoader, DataLoader, LoaderRegistry};
use artemis_server::{Error, LoaderContext, Request, Server, Value, stream};

use crate::common::{data, run};

type BatchLog = Arc<Mutex<Vec<(String, Vec<i64>)>>>;

#[derive(Clone, Debug)]
struct Locale(&'static str);

#[derive(Clone, Debug)]
struct Tenant(String);

#[derive(Clone)]
struct TaggedLoader {
    tag: String,
    log: BatchLog,
}

impl BatchLoader for TaggedLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.log.lock().unwrap().push((self.tag.clone(), sorted));
        let tag = self.tag.clone();
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{tag}:{k}")))
            .collect()))
    }
}

#[derive(Clone)]
struct RegistryLoader {
    prefix: String,
    log: BatchLog,
}

impl BatchLoader for RegistryLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.log.lock().unwrap().push((self.prefix.clone(), sorted));
        let prefix = self.prefix.clone();
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{prefix}:{k}")))
            .collect()))
    }
}

/// Secondary loader type to test multi-loader lazy slots and chaining.
#[derive(Clone)]
struct HopLoader {
    multiplier: i64,
    log: BatchLog,
}

impl BatchLoader for HopLoader {
    type Key = i64;
    type Value = i64;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.log
            .lock()
            .unwrap()
            .push((format!("hop*{}", self.multiplier), sorted));
        let m = self.multiplier;
        std::future::ready(Ok(keys.iter().map(|&k| (k, k * m)).collect()))
    }
}

#[derive(Clone)]
struct YieldOnceLoader {
    prefix: String,
    log: BatchLog,
}

impl BatchLoader for YieldOnceLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.log.lock().unwrap().push((self.prefix.clone(), sorted));
        let prefix = self.prefix.clone();
        let out: HashMap<_, _> = keys.iter().map(|&k| (k, format!("{prefix}:{k}"))).collect();
        async move {
            tokio::task::yield_now().await;
            Ok(out)
        }
    }
}

#[derive(Clone)]
struct PanicOnceLoader {
    should_panic: Arc<AtomicBool>,
}

impl BatchLoader for PanicOnceLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        assert!(
            !self.should_panic.swap(false, Ordering::SeqCst),
            "boom inside load_batch"
        );
        std::future::ready(Ok(keys.iter().map(|&k| (k, format!("ok:{k}"))).collect()))
    }
}

struct PassThroughWrapper(Arc<AtomicUsize>);

impl FieldWrapper for PassThroughWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.0.fetch_add(1, Ordering::SeqCst);
        next.resolve(ctx)
    }
}

impl Instrumentation for PassThroughWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[derive(Clone)]
struct ReentrantLoader {
    log: BatchLog,
}

impl BatchLoader for ReentrantLoader {
    type Key = i64;
    type Value = i64;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.log
            .lock()
            .unwrap()
            .push(("reentrant".to_owned(), sorted));
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, if k > 0 { k - 1 } else { 0 }))
            .collect()))
    }
}

struct PendingForeverLoader {
    started: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl BatchLoader for PendingForeverLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        _keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        self.started.store(true, Ordering::SeqCst);
        DropFlagFut(Arc::clone(&self.dropped))
    }
}

struct DropFlagFut(Arc<AtomicBool>);

impl Future for DropFlagFut {
    type Output = Result<HashMap<i64, String>, std::convert::Infallible>;

    fn poll(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}

impl Drop for DropFlagFut {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct RecordingDispatcher {
    label: &'static str,
    pending: AtomicBool,
    log: Arc<Mutex<Vec<&'static str>>>,
}

impl BatchDispatcher for RecordingDispatcher {
    fn has_pending(&self) -> bool {
        self.pending.load(Ordering::SeqCst)
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        self.pending.store(false, Ordering::SeqCst);
        self.log.lock().unwrap().push(self.label);
        Box::pin(std::future::ready(1))
    }
}

fn context_tag(ctx: LoaderContext<'_>) -> String {
    let locale = ctx.data::<Locale>().map_or("none", |l| l.0);
    let tenant = ctx
        .data_arc::<Tenant>()
        .map_or_else(|| "anon".to_owned(), |t| t.0.clone());
    format!("{locale}:{tenant}")
}

fn missing() -> Error {
    Error::internal_message("missing loader entry")
}

#[test]
fn context_aware_factories_coalesce_siblings_wrapper_and_entities() {
    let main_log: BatchLog = Arc::default();
    let named_log: BatchLog = Arc::default();
    let wrapper_calls = Arc::new(AtomicUsize::new(0));
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
        type Query { a: String! b: String! namedA: String! namedB: String! }
        type Item @key(fields: "id") { id: ID! label: String! }
    "#;
    let (ml, nl) = (Arc::clone(&main_log), Arc::clone(&named_log));
    let server = Server::builder()
        .sdl(sdl)
        .app_data(Locale("en"))
        .app_data_arc(Arc::new(Tenant("default".to_owned())))
        .instrumentation(PassThroughWrapper(Arc::clone(&wrapper_calls)))
        .loader_factory_with_context(move |ctx| {
            DataLoader::new(TaggedLoader {
                tag: context_tag(ctx),
                log: Arc::clone(&ml),
            })
        })
        .loader_factory_named_with_context("alt", move |ctx| {
            DataLoader::new(TaggedLoader {
                tag: format!("alt:{}", context_tag(ctx)),
                log: Arc::clone(&nl),
            })
        })
        .query("a", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .query("b", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(2).await?.ok_or_else(missing) })
        })
        .query("namedA", |ctx| {
            let loader = ctx.loader_named::<TaggedLoader>("alt")?;
            Ok(async move { loader.load(10).await?.ok_or_else(missing) })
        })
        .query("namedB", |ctx| {
            let loader = ctx.loader_named::<TaggedLoader>("alt")?;
            Ok(async move { loader.load(20).await?.ok_or_else(missing) })
        })
        .entity("Item", |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let n: i64 = id.parse().unwrap_or(0);
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move {
                let label = loader.load(n).await?.ok_or_else(missing)?;
                Ok(Value::object([
                    ("id", Value::from(id)),
                    ("label", Value::from(label)),
                ]))
            })
        })
        .build()
        .expect("server");

    let query = r#"{ a b namedA namedB _entities(representations: [{ __typename: "Item", id: "3" }]) { ... on Item { id label } } }"#;
    let req = Request::new(query).data(Locale("fr"));
    let got = data(&server, req);
    assert_eq!(
        got,
        r#"{"a":"fr:default:1","b":"fr:default:2","namedA":"alt:fr:default:10","namedB":"alt:fr:default:20","_entities":[{"id":"3","label":"fr:default:3"}]}"#
    );
    assert!(wrapper_calls.load(Ordering::SeqCst) >= 5);
    assert_eq!(
        *main_log.lock().unwrap(),
        vec![("fr:default".to_owned(), vec![1, 2, 3])]
    );
    assert_eq!(
        *named_log.lock().unwrap(),
        vec![("alt:fr:default".to_owned(), vec![10, 20])]
    );
}

#[tokio::test]
async fn concurrent_requests_isolate_context_aware_loaders() {
    let log: BatchLog = Arc::default();
    let l = Arc::clone(&log);
    let server = Server::builder()
        .sdl("type Query { x: String! y: String! }")
        .loader_factory_with_data(move |rd| {
            let prefix = rd
                .get::<Tenant>()
                .map_or("none", |t| t.0.as_str())
                .to_owned();
            DataLoader::new(YieldOnceLoader {
                prefix,
                log: Arc::clone(&l),
            })
        })
        .query("x", |ctx| {
            let loader = ctx.loader::<YieldOnceLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .query("y", |ctx| {
            let loader = ctx.loader::<YieldOnceLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    let r1 = server.execute(Request::new("{ x y }").data(Tenant("t1".to_owned())));
    let r2 = server.execute(Request::new("{ x y }").data(Tenant("t2".to_owned())));
    let (a, b) = tokio::join!(r1, r2);
    assert_eq!(
        a.data.expect("data").to_json_string(),
        r#"{"x":"t1:1","y":"t1:1"}"#
    );
    assert_eq!(
        b.data.expect("data").to_json_string(),
        r#"{"x":"t2:1","y":"t2:1"}"#
    );
    let batches = log.lock().unwrap();
    assert_eq!(
        batches.len(),
        2,
        "expected one coalesced wave per request: {batches:?}"
    );
}

#[test]
fn multi_loader_server_is_scope_lazy_and_preserves_registration_order() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let (o1, o2, o3) = (Arc::clone(&order), Arc::clone(&order), Arc::clone(&order));
    let log: BatchLog = Arc::default();
    let (l1, l2, l3) = (Arc::clone(&log), Arc::clone(&log), Arc::clone(&log));

    let server = Server::builder()
        .sdl("type Query { plain: String! one: String! }")
        .loader_factory_with_context(move |_| {
            o1.lock().unwrap().push("one");
            DataLoader::new(TaggedLoader {
                tag: "one".to_owned(),
                log: Arc::clone(&l1),
            })
        })
        .loader_factory_named_with_data("two", move |_| {
            o2.lock().unwrap().push("two");
            DataLoader::new(TaggedLoader {
                tag: "two".to_owned(),
                log: Arc::clone(&l2),
            })
        })
        .loader_factory_with_context(move |_| {
            o3.lock().unwrap().push("three");
            DataLoader::new(HopLoader {
                multiplier: 2,
                log: Arc::clone(&l3),
            })
        })
        .query("plain", |_| Ok("ok"))
        .query("one", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(5).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    assert_eq!(
        data(&server, Request::new("{ plain }")),
        r#"{"plain":"ok"}"#
    );
    assert!(order.lock().unwrap().is_empty());

    assert_eq!(data(&server, Request::new("{ one }")), r#"{"one":"one:5"}"#);
    assert_eq!(*order.lock().unwrap(), vec!["one", "two", "three"]);
}

#[test]
fn composed_scope_and_loader_registry_dispatch_same_wave_and_chain_both_ways() {
    let scope_log: BatchLog = Arc::default();
    let hop_log: BatchLog = Arc::default();
    let (sl, hl) = (Arc::clone(&scope_log), Arc::clone(&hop_log));

    let server = Server::builder()
        .sdl("type Query { s1: String! s2: String! r1: String! r2: String! sToR: String! rToS: String! }")
        .loader_factory_with_data(move |rd| {
            let tag = rd.get::<Tenant>().map_or("srv", |t| t.0.as_str()).to_owned();
            DataLoader::new(TaggedLoader {
                tag,
                log: Arc::clone(&sl),
            })
        })
        .loader_factory_with_context(move |_| {
            DataLoader::new(HopLoader {
                multiplier: 10,
                log: Arc::clone(&hl),
            })
        })
        .query("s1", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .query("s2", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(2).await?.ok_or_else(missing) })
        })
        .query("r1", |ctx| {
            let loader = ctx
                .data_arc::<LoaderRegistry>()?
                .get::<RegistryLoader>()
                .expect("reg loader")
                .clone();
            Ok(async move { loader.load(3).await?.ok_or_else(missing) })
        })
        .query("r2", |ctx| {
            let loader = ctx
                .data_arc::<LoaderRegistry>()?
                .get::<RegistryLoader>()
                .expect("reg loader")
                .clone();
            Ok(async move { loader.load(4).await?.ok_or_else(missing) })
        })
        .query("sToR", |ctx| {
            let hop = ctx.loader::<HopLoader>()?;
            let reg = ctx.data_arc::<LoaderRegistry>()?;
            let reg_loader = reg.get::<RegistryLoader>().expect("reg loader").clone();
            Ok(async move {
                let n = hop.load(2).await?.ok_or_else(missing)?;
                reg_loader.load(n).await?.ok_or_else(missing)
            })
        })
        .query("rToS", |ctx| {
            let reg = ctx.data_arc::<LoaderRegistry>()?;
            let reg_loader = reg.get::<RegistryLoader>().expect("reg loader").clone();
            let srv = ctx.loader::<TaggedLoader>()?;
            Ok(async move {
                let s = reg_loader.load(5).await?.ok_or_else(missing)?;
                let len = i64::try_from(s.len()).unwrap_or(0);
                srv.load(len).await?.ok_or_else(missing)
            })
        })
        .build()
        .expect("server");

    let registry_log: BatchLog = Arc::default();
    let reg = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "reg".to_owned(),
            log: Arc::clone(&registry_log),
        })),
    );
    let req = Request::new("{ s1 s2 r1 r2 sToR rToS }")
        .data(Tenant("srv".to_owned()))
        .loader_registry(reg);
    let got = data(&server, req);
    assert_eq!(
        got,
        r#"{"s1":"srv:1","s2":"srv:2","r1":"reg:3","r2":"reg:4","sToR":"reg:20","rToS":"srv:5"}"#
    );
    assert_eq!(
        *scope_log.lock().unwrap(),
        vec![("srv".to_owned(), vec![1, 2]), ("srv".to_owned(), vec![5])]
    );
    assert_eq!(
        *hop_log.lock().unwrap(),
        vec![("hop*10".to_owned(), vec![2])]
    );
    assert_eq!(
        *registry_log.lock().unwrap(),
        vec![
            ("reg".to_owned(), vec![3, 4, 5]),
            ("reg".to_owned(), vec![20])
        ]
    );
}

#[test]
fn request_dispatcher_without_server_loaders_and_multi_dispatcher_compose() {
    let reg_log: BatchLog = Arc::default();
    let custom_log = Arc::new(Mutex::new(Vec::new()));
    let custom = Arc::new(RecordingDispatcher {
        label: "custom",
        pending: AtomicBool::new(true),
        log: Arc::clone(&custom_log),
    });
    let server = Server::builder()
        .sdl("type Query { item: String! }")
        .query("item", |ctx| {
            let loader = ctx
                .data::<LoaderRegistry>()?
                .get::<RegistryLoader>()
                .expect("loader")
                .clone();
            Ok(async move { loader.load(7).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    let reg = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "only-reg".to_owned(),
            log: Arc::clone(&reg_log),
        })),
    );
    let req = Request::new("{ item }")
        .dispatcher(custom)
        .loader_registry(reg);
    assert_eq!(data(&server, req), r#"{"item":"only-reg:7"}"#);
    assert_eq!(*custom_log.lock().unwrap(), vec!["custom"]);
    assert_eq!(
        *reg_log.lock().unwrap(),
        vec![("only-reg".to_owned(), vec![7])]
    );
}

#[test]
fn drop_mid_await_and_panic_in_load_batch_do_not_poison_tls_scope() {
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let (st, dr) = (Arc::clone(&started), Arc::clone(&dropped));
    let should_panic = Arc::new(AtomicBool::new(true));
    let sp = Arc::clone(&should_panic);

    let cancel_server = Server::builder()
        .sdl("type Query { hang: String! }")
        .loader_factory(move || {
            DataLoader::new(PendingForeverLoader {
                started: Arc::clone(&st),
                dropped: Arc::clone(&dr),
            })
        })
        .query("hang", |ctx| {
            let loader = ctx.loader::<PendingForeverLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .build()
        .expect("cancel server");

    {
        let mut fut = Box::pin(cancel_server.execute(Request::new("{ hang }")));
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(started.load(Ordering::SeqCst));
    }
    assert!(
        dropped.load(Ordering::SeqCst),
        "dropping execution future must drop in-flight batch"
    );

    let panic_server = Server::builder()
        .sdl("type Query { boom: String! }")
        .loader_factory(move || {
            DataLoader::new(PanicOnceLoader {
                should_panic: Arc::clone(&sp),
            })
        })
        .query("boom", |ctx| {
            let loader = ctx.loader::<PanicOnceLoader>()?;
            Ok(async move { loader.load(9).await?.ok_or_else(missing) })
        })
        .build()
        .expect("panic server");

    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run(&panic_server, Request::new("{ boom }"))
    }));
    assert!(caught.is_err());
    assert_eq!(
        data(&panic_server, Request::new("{ boom }")),
        r#"{"boom":"ok:9"}"#
    );
}

#[test]
fn reentrant_self_loading_and_defer_with_request_scoped_loader() {
    let reentrant_log: BatchLog = Arc::default();
    let rl = Arc::clone(&reentrant_log);
    let server = Server::builder()
        .sdl("type Query { chain: Int! deferred: String! }")
        .incremental_delivery(true)
        .loader_factory(move || {
            DataLoader::new(ReentrantLoader {
                log: Arc::clone(&rl),
            })
        })
        .query("chain", |ctx| {
            let loader = ctx.loader::<ReentrantLoader>()?;
            Ok(async move {
                let step1 = loader.load(2).await?.ok_or_else(missing)?;
                let step2 = loader.load(step1).await?.ok_or_else(missing)?;
                loader.load(step2).await?.ok_or_else(missing)
            })
        })
        .query("deferred", |ctx| {
            let loader = ctx
                .data::<LoaderRegistry>()?
                .get::<RegistryLoader>()
                .expect("reg")
                .clone();
            Ok(async move { loader.load(4).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    let reg_log: BatchLog = Arc::default();
    let reg = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "def".to_owned(),
            log: Arc::clone(&reg_log),
        })),
    );
    let payloads = artemis_test::block_on(async {
        let mut s = server
            .execute_incremental(
                Request::new("{ chain ... @defer { deferred } }").loader_registry(reg),
            )
            .await
            .expect("incremental");
        let mut out = Vec::new();
        while let Some(item) = s.next().await {
            out.push(item.to_json_string());
        }
        out
    });
    assert!(payloads[0].contains(r#""chain":0"#), "{payloads:?}");
    assert!(
        payloads.iter().any(|p| p.contains(r#""deferred":"def:4""#)),
        "{payloads:?}"
    );
    assert_eq!(
        *reentrant_log.lock().unwrap(),
        vec![
            ("reentrant".to_owned(), vec![2]),
            ("reentrant".to_owned(), vec![1]),
            ("reentrant".to_owned(), vec![0]),
        ]
    );
    assert_eq!(*reg_log.lock().unwrap(), vec![("def".to_owned(), vec![4])]);
}

#[test]
fn subscription_combines_per_event_context_loader_and_request_registry() {
    let scope_log: BatchLog = Arc::default();
    let reg_log: BatchLog = Arc::default();
    let sl = Arc::clone(&scope_log);
    let server = Server::builder()
        .sdl(
            "type Query { ok: Boolean } \
             type Subscription { tick: Tick! } \
             type Tick { srv: String! reg: String! }",
        )
        .query("ok", |_| Ok(true))
        .loader_factory_with_data(move |rd| {
            let tag = rd
                .get::<Tenant>()
                .map_or("sub", |t| t.0.as_str())
                .to_owned();
            DataLoader::new(TaggedLoader {
                tag,
                log: Arc::clone(&sl),
            })
        })
        .subscription("tick", |_| {
            Ok(stream::iter([
                Value::object([("id", Value::Int(1))]),
                Value::object([("id", Value::Int(1))]),
            ]))
        })
        .resolver("Tick", "srv", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(id).await?.ok_or_else(missing) })
        })
        .resolver("Tick", "reg", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            let loader = ctx
                .data::<LoaderRegistry>()?
                .get::<RegistryLoader>()
                .expect("reg")
                .clone();
            Ok(async move { loader.load(id).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    let reg = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "subreg".to_owned(),
            log: Arc::clone(&reg_log),
        })),
    );
    let req = Request::new("subscription { tick { srv reg } }")
        .data(Tenant("ev".to_owned()))
        .loader_registry(reg);
    let events = artemis_test::block_on(async {
        let mut s = server.subscribe(req).await.expect("subscribed");
        let mut out = Vec::new();
        while let Some(ev) = s.next().await {
            out.push(ev.to_json_string());
        }
        out
    });
    assert_eq!(
        events,
        vec![
            r#"{"data":{"tick":{"srv":"ev:1","reg":"subreg:1"}}}"#,
            r#"{"data":{"tick":{"srv":"ev:1","reg":"subreg:1"}}}"#,
        ]
    );
    // Server scope is fresh per event (no stale cache), while the attached registry dispatches and caches across events.
    assert_eq!(
        *scope_log.lock().unwrap(),
        vec![("ev".to_owned(), vec![1]), ("ev".to_owned(), vec![1])]
    );
    assert_eq!(
        *reg_log.lock().unwrap(),
        vec![("subreg".to_owned(), vec![1])]
    );
}
