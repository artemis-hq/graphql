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
        let mut fut = std::pin::pin!(cancel_server.execute(Request::new("{ hang }")));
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

/// A request-attached dispatcher that, like the server's own lazy scope, only
/// reports itself active once a resolver has taken its loader.
struct LazilyActiveDispatcher {
    registry: LoaderRegistry,
    active: AtomicBool,
}

impl LazilyActiveDispatcher {
    fn loader(&self) -> DataLoader<RegistryLoader> {
        self.active.store(true, Ordering::SeqCst);
        self.registry.get::<RegistryLoader>().expect("reg").clone()
    }
}

impl BatchDispatcher for LazilyActiveDispatcher {
    fn has_pending(&self) -> bool {
        self.registry.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.registry.dispatch_all())
    }

    fn is_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }
}

/// `is_active()` only decides whether the *source* is driven: a dispatcher
/// still inactive when the subscribe step returns must keep driving events,
/// whether or not the server registers loaders of its own.
#[test]
fn subscription_events_keep_a_dispatcher_that_was_inactive_at_subscribe_time() {
    for server_has_loaders in [false, true] {
        let scope_log: BatchLog = Arc::default();
        let reg_log: BatchLog = Arc::default();
        let mut builder = Server::builder()
            .sdl(
                "type Query { ok: Boolean } \
                 type Subscription { tick: Tick! } \
                 type Tick { reg: String! }",
            )
            .query("ok", |_| Ok(true))
            .subscription("tick", |_| {
                Ok(stream::iter(
                    [1, 2].map(|id| Value::object([("id", Value::Int(id))])),
                ))
            })
            .resolver("Tick", "reg", |ctx| {
                let id: i64 = ctx.parent_field("id")?;
                let loader = ctx.data::<LazilyActiveDispatcher>()?.loader();
                Ok(async move { loader.load(id).await?.ok_or_else(missing) })
            });
        if server_has_loaders {
            builder = builder.loader(TaggedLoader {
                tag: "srv".to_owned(),
                log: Arc::clone(&scope_log),
            });
        }
        let server = builder.build().expect("server");

        let lazy = Arc::new(LazilyActiveDispatcher {
            registry: LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
                prefix: "lazy".to_owned(),
                log: Arc::clone(&reg_log),
            })),
            active: AtomicBool::new(false),
        });
        let mut req = Request::new("subscription { tick { reg } }")
            .dispatcher(Arc::clone(&lazy) as Arc<dyn BatchDispatcher>);
        req.data.insert_arc(lazy);

        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut subscribe = std::pin::pin!(server.subscribe(req));
        let Poll::Ready(Ok(mut events)) = subscribe.as_mut().poll(&mut cx) else {
            panic!("subscribe resolver is synchronous");
        };
        for expected in ["lazy:1", "lazy:2"] {
            // Every loader is ready at once, so one poll must finish the event;
            // `Pending` means nothing drives the attached dispatcher.
            let next = std::pin::pin!(events.next()).poll(&mut cx);
            let Poll::Ready(Some(event)) = next else {
                panic!("event stalled (server_has_loaders: {server_has_loaders})");
            };
            assert_eq!(
                event.to_json_string(),
                format!(r#"{{"data":{{"tick":{{"reg":"{expected}"}}}}}}"#)
            );
        }
        assert_eq!(
            *reg_log.lock().unwrap(),
            vec![("lazy".to_owned(), vec![1]), ("lazy".to_owned(), vec![2])]
        );
        assert!(scope_log.lock().unwrap().is_empty());
    }
}

/// A composed wave (server loader and attached registry both in flight) that
/// is dropped, or whose registry half panics, drops the other half's batch
/// too and leaves the server usable.
#[test]
fn composed_wave_drop_and_panic_release_both_dispatchers() {
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let (st, dr) = (Arc::clone(&started), Arc::clone(&dropped));
    let server = Server::builder()
        .sdl("type Query { hang: String regHang: String regBoom: String }")
        .loader_factory(move || {
            DataLoader::new(PendingForeverLoader {
                started: Arc::clone(&st),
                dropped: Arc::clone(&dr),
            })
        })
        .query("hang", |ctx| {
            let loader = ctx.loader::<PendingForeverLoader>()?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .query("regHang", |ctx| {
            let registry = ctx.data::<LoaderRegistry>()?;
            let loader = registry.get::<PendingForeverLoader>().expect("reg").clone();
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .query("regBoom", |ctx| {
            let registry = ctx.data::<LoaderRegistry>()?;
            let loader = registry.get::<PanicOnceLoader>().expect("reg").clone();
            Ok(async move { Ok(loader.load(9).await?) })
        })
        .build()
        .expect("server");

    let reg_started = Arc::new(AtomicBool::new(false));
    let reg_dropped = Arc::new(AtomicBool::new(false));
    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(PendingForeverLoader {
                started: Arc::clone(&reg_started),
                dropped: Arc::clone(&reg_dropped),
            }))
            .loader(DataLoader::new(PanicOnceLoader {
                should_panic: Arc::new(AtomicBool::new(true)),
            })),
    );
    let mut cx = Context::from_waker(std::task::Waker::noop());

    let request = Request::new("{ hang regHang }").loader_registry(Arc::clone(&registry));
    let mut fut = Box::pin(server.execute(request));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(started.swap(false, Ordering::SeqCst));
    assert!(reg_started.load(Ordering::SeqCst));
    assert!(!dropped.load(Ordering::SeqCst) && !reg_dropped.load(Ordering::SeqCst));
    drop(fut);
    assert!(dropped.swap(false, Ordering::SeqCst));
    assert!(reg_dropped.load(Ordering::SeqCst));

    let request = Request::new("{ hang regBoom }").loader_registry(Arc::clone(&registry));
    let mut fut = Box::pin(server.execute(request));
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = fut.as_mut().poll(&mut cx);
    }));
    assert!(caught.is_err());
    drop(fut);
    assert!(
        started.load(Ordering::SeqCst),
        "both halves were dispatched"
    );
    assert!(dropped.load(Ordering::SeqCst));

    let request = Request::new("{ regBoom }").loader_registry(registry);
    assert_eq!(data(&server, request), r#"{"regBoom":"ok:9"}"#);
}

#[test]
fn loader_registry_without_server_loaders_resolves_typed_and_named_in_single_wave() {
    let typed_log: BatchLog = Arc::default();
    let named_log: BatchLog = Arc::default();

    // Server has ZERO `ServerBuilder::loader*` registrations.
    let server = Server::builder()
        .sdl("type Query { t1: String! t2: String! n1: String! n2: String! }")
        .query("t1", |ctx| {
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .query("t2", |ctx| {
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(2).await?.ok_or_else(missing) })
        })
        .query("n1", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("custom")?;
            Ok(async move { loader.load(10).await?.ok_or_else(missing) })
        })
        .query("n2", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("custom")?;
            Ok(async move { loader.load(20).await?.ok_or_else(missing) })
        })
        .build()
        .expect("server");

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(RegistryLoader {
                prefix: "typed".to_owned(),
                log: Arc::clone(&typed_log),
            }))
            .loader_named(
                "custom",
                DataLoader::new(RegistryLoader {
                    prefix: "custom".to_owned(),
                    log: Arc::clone(&named_log),
                }),
            ),
    );

    let got = data(
        &server,
        Request::new("{ t1 t2 n1 n2 }").loader_registry(registry),
    );
    assert_eq!(
        got,
        r#"{"t1":"typed:1","t2":"typed:2","n1":"custom:10","n2":"custom:20"}"#
    );
    // All sibling loads coalesce and dispatch in a single wave per loader.
    assert_eq!(
        *typed_log.lock().unwrap(),
        vec![("typed".to_owned(), vec![1, 2])]
    );
    assert_eq!(
        *named_log.lock().unwrap(),
        vec![("custom".to_owned(), vec![10, 20])]
    );
}

#[test]
fn mixed_server_factory_and_request_registry_resolve_via_ctx_loader_in_same_wave() {
    let scope_log: BatchLog = Arc::default();
    let registry_log: BatchLog = Arc::default();
    let named_log: BatchLog = Arc::default();
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let sl = Arc::clone(&scope_log);
    let fc = Arc::clone(&factory_calls);

    // Single server-registered typed loader exercises `Shared::single_typed_loader`.
    let server = Server::builder()
        .sdl("type Query { s1: String! s2: String! r1: String! r2: String! rn: String! chain: String! }")
        .loader_factory(move || {
            fc.fetch_add(1, Ordering::SeqCst);
            DataLoader::new(TaggedLoader {
                tag: "srv".to_owned(),
                log: Arc::clone(&sl),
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
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(3).await?.ok_or_else(missing) })
        })
        .query("r2", |ctx| {
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(4).await?.ok_or_else(missing) })
        })
        .query("rn", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("extra")?;
            Ok(async move { loader.load(9).await?.ok_or_else(missing) })
        })
        .query("chain", |ctx| {
            let srv = ctx.loader::<TaggedLoader>()?;
            let reg = ctx.loader::<RegistryLoader>()?;
            Ok(async move {
                let first = reg.load(5).await?.ok_or_else(missing)?;
                let len = i64::try_from(first.len()).unwrap_or(0);
                srv.load(len).await?.ok_or_else(missing)
            })
        })
        .build()
        .expect("server");

    // Touching only the registry loader must not instantiate the server's lazy factory.
    let reg_only_log: BatchLog = Arc::default();
    let reg_only = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "reg".to_owned(),
            log: Arc::clone(&reg_only_log),
        })),
    );
    assert_eq!(
        data(&server, Request::new("{ r1 r2 }").loader_registry(reg_only)),
        r#"{"r1":"reg:3","r2":"reg:4"}"#
    );
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        *reg_only_log.lock().unwrap(),
        vec![("reg".to_owned(), vec![3, 4])]
    );

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(RegistryLoader {
                prefix: "reg".to_owned(),
                log: Arc::clone(&registry_log),
            }))
            .loader_named(
                "extra",
                DataLoader::new(RegistryLoader {
                    prefix: "ext".to_owned(),
                    log: Arc::clone(&named_log),
                }),
            ),
    );
    assert_eq!(
        data(
            &server,
            Request::new("{ s1 s2 r1 r2 rn chain }").loader_registry(registry)
        ),
        r#"{"s1":"srv:1","s2":"srv:2","r1":"reg:3","r2":"reg:4","rn":"ext:9","chain":"srv:5"}"#
    );
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *scope_log.lock().unwrap(),
        vec![("srv".to_owned(), vec![1, 2]), ("srv".to_owned(), vec![5])]
    );
    assert_eq!(
        *registry_log.lock().unwrap(),
        vec![("reg".to_owned(), vec![3, 4, 5])]
    );
    assert_eq!(
        *named_log.lock().unwrap(),
        vec![("ext".to_owned(), vec![9])]
    );
}

#[test]
fn single_server_loader_takes_precedence_over_request_loader_registry() {
    let single_srv_log: BatchLog = Arc::default();
    let single_reg_log: BatchLog = Arc::default();
    let ssl = Arc::clone(&single_srv_log);
    let single_server = Server::builder()
        .sdl("type Query { item: String! }")
        .loader_factory(move || {
            DataLoader::new(TaggedLoader {
                tag: "srv-single".to_owned(),
                log: Arc::clone(&ssl),
            })
        })
        .query("item", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .build()
        .expect("single_server");

    let single_reg = Arc::new(LoaderRegistry::new().loader(DataLoader::new(TaggedLoader {
        tag: "reg-single".to_owned(),
        log: Arc::clone(&single_reg_log),
    })));
    assert_eq!(
        data(
            &single_server,
            Request::new("{ item }").loader_registry(single_reg)
        ),
        r#"{"item":"srv-single:1"}"#
    );
    assert_eq!(
        *single_srv_log.lock().unwrap(),
        vec![("srv-single".to_owned(), vec![1])]
    );
    assert!(single_reg_log.lock().unwrap().is_empty());
}

#[test]
fn multi_server_loaders_take_precedence_and_named_type_mismatch_falls_back() {
    let srv_typed_log: BatchLog = Arc::default();
    let srv_named_log: BatchLog = Arc::default();
    let reg_typed_log: BatchLog = Arc::default();
    let reg_named_same_log: BatchLog = Arc::default();
    let reg_named_other_type_log: BatchLog = Arc::default();
    let (stl, snl) = (Arc::clone(&srv_typed_log), Arc::clone(&srv_named_log));

    let multi_server = Server::builder()
        .sdl("type Query { typed: String! namedSame: String! namedOtherType: String! }")
        .loader_factory(move || {
            DataLoader::new(TaggedLoader {
                tag: "srv-typed".to_owned(),
                log: Arc::clone(&stl),
            })
        })
        .loader_factory_named("shared", move || {
            DataLoader::new(TaggedLoader {
                tag: "srv-named".to_owned(),
                log: Arc::clone(&snl),
            })
        })
        .query("typed", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { loader.load(1).await?.ok_or_else(missing) })
        })
        .query("namedSame", |ctx| {
            let loader = ctx.loader_named::<TaggedLoader>("shared")?;
            Ok(async move { loader.load(2).await?.ok_or_else(missing) })
        })
        .query("namedOtherType", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("shared")?;
            Ok(async move { loader.load(3).await?.ok_or_else(missing) })
        })
        .build()
        .expect("multi_server");

    let reg_collision = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(TaggedLoader {
                tag: "reg-typed".to_owned(),
                log: Arc::clone(&reg_typed_log),
            }))
            .loader_named(
                "shared",
                DataLoader::new(TaggedLoader {
                    tag: "reg-named".to_owned(),
                    log: Arc::clone(&reg_named_same_log),
                }),
            ),
    );
    assert_eq!(
        data(
            &multi_server,
            Request::new("{ typed namedSame }").loader_registry(reg_collision)
        ),
        r#"{"typed":"srv-typed:1","namedSame":"srv-named:2"}"#
    );
    assert_eq!(
        *srv_typed_log.lock().unwrap(),
        vec![("srv-typed".to_owned(), vec![1])]
    );
    assert_eq!(
        *srv_named_log.lock().unwrap(),
        vec![("srv-named".to_owned(), vec![2])]
    );
    assert!(reg_typed_log.lock().unwrap().is_empty());
    assert!(reg_named_same_log.lock().unwrap().is_empty());

    // Named loader with matching name on server but different `BatchLoader` type falls
    // back to the request's `LoaderRegistry` when the registry has that `(name, L)`.
    let reg_other_type = Arc::new(LoaderRegistry::new().loader_named(
        "shared",
        DataLoader::new(RegistryLoader {
            prefix: "reg-other-type".to_owned(),
            log: Arc::clone(&reg_named_other_type_log),
        }),
    ));
    assert_eq!(
        data(
            &multi_server,
            Request::new("{ namedOtherType }").loader_registry(reg_other_type)
        ),
        r#"{"namedOtherType":"reg-other-type:3"}"#
    );
    assert_eq!(
        *reg_named_other_type_log.lock().unwrap(),
        vec![("reg-other-type".to_owned(), vec![3])]
    );
}

#[test]
fn missing_loader_returns_exact_descriptive_error_with_or_without_registry() {
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let fc = Arc::clone(&factory_calls);
    let unused_log: BatchLog = Arc::default();
    let ul = Arc::clone(&unused_log);

    let bare_server = Server::builder()
        .sdl("type Query { typed: String named: String }")
        .expose_internal_errors(true)
        .query("typed", |ctx| {
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .query("named", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("missing")?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .build()
        .expect("bare_server");

    let single_server = Server::builder()
        .sdl("type Query { typed: String named: String }")
        .expose_internal_errors(true)
        .loader_factory(move || {
            fc.fetch_add(1, Ordering::SeqCst);
            DataLoader::new(TaggedLoader {
                tag: "srv".to_owned(),
                log: Arc::clone(&ul),
            })
        })
        .query("typed", |ctx| {
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .query("named", |ctx| {
            let loader = ctx.loader_named::<RegistryLoader>("missing")?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .build()
        .expect("single_server");

    let expected_typed = format!(
        "no dataloader `{}` is registered (register it with ServerBuilder::loader)",
        std::any::type_name::<RegistryLoader>()
    );
    let expected_named = format!(
        "no dataloader named \"missing\" of type `{}` is registered",
        std::any::type_name::<RegistryLoader>()
    );

    let unrelated_registry = || {
        Arc::new(
            LoaderRegistry::new()
                .loader(DataLoader::new(TaggedLoader {
                    tag: "other".to_owned(),
                    log: Arc::default(),
                }))
                .loader_named(
                    "other",
                    DataLoader::new(RegistryLoader {
                        prefix: "other".to_owned(),
                        log: Arc::default(),
                    }),
                ),
        )
    };

    for server in [&bare_server, &single_server] {
        // Without a LoaderRegistry attached.
        let r_typed = run(server, Request::new("{ typed }"));
        assert_eq!(r_typed.errors.len(), 1, "{:?}", r_typed.errors);
        assert_eq!(r_typed.errors[0].message, expected_typed);

        let r_named = run(server, Request::new("{ named }"));
        assert_eq!(r_named.errors.len(), 1, "{:?}", r_named.errors);
        assert_eq!(r_named.errors[0].message, expected_named);

        // With a LoaderRegistry attached that does not contain the requested loader.
        let r_typed_reg = run(
            server,
            Request::new("{ typed }").loader_registry(unrelated_registry()),
        );
        assert_eq!(r_typed_reg.errors.len(), 1, "{:?}", r_typed_reg.errors);
        assert_eq!(r_typed_reg.errors[0].message, expected_typed);

        let r_named_reg = run(
            server,
            Request::new("{ named }").loader_registry(unrelated_registry()),
        );
        assert_eq!(r_named_reg.errors.len(), 1, "{:?}", r_named_reg.errors);
        assert_eq!(r_named_reg.errors[0].message, expected_named);
    }

    assert_eq!(
        factory_calls.load(Ordering::SeqCst),
        0,
        "missing-loader fallback must not initialize unrelated server factories"
    );
}

#[test]
fn subscription_resolves_ctx_loader_from_request_loader_registry_across_events() {
    let reg_log: BatchLog = Arc::default();
    let named_log: BatchLog = Arc::default();

    let reg_only_server = Server::builder()
        .sdl(
            "type Query { ok: Boolean } \
             type Subscription { tick: Tick! } \
             type Tick { typed: String! named: String! }",
        )
        .query("ok", |_| Ok(true))
        .subscription("tick", |ctx| {
            let setup_loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move {
                let prefix = setup_loader.load(0).await?.ok_or_else(missing)?;
                assert_eq!(prefix, "subreg:0");
                Ok(stream::iter([
                    Value::object([("id", Value::Int(1))]),
                    Value::object([("id", Value::Int(1))]),
                    Value::object([("id", Value::Int(2))]),
                ]))
            })
        })
        .resolver("Tick", "typed", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(id).await?.ok_or_else(missing) })
        })
        .resolver("Tick", "named", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            let loader = ctx.loader_named::<RegistryLoader>("alt")?;
            Ok(async move { loader.load(id).await?.ok_or_else(missing) })
        })
        .build()
        .expect("reg_only_server");

    let reg = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(RegistryLoader {
                prefix: "subreg".to_owned(),
                log: Arc::clone(&reg_log),
            }))
            .loader_named(
                "alt",
                DataLoader::new(RegistryLoader {
                    prefix: "subnamed".to_owned(),
                    log: Arc::clone(&named_log),
                }),
            ),
    );
    let events = artemis_test::block_on(async {
        let mut s = reg_only_server
            .subscribe(Request::new("subscription { tick { typed named } }").loader_registry(reg))
            .await
            .expect("subscribed");
        let mut out = Vec::new();
        while let Some(ev) = s.next().await {
            out.push(ev.to_json_string());
        }
        out
    });
    assert_eq!(
        events,
        vec![
            r#"{"data":{"tick":{"typed":"subreg:1","named":"subnamed:1"}}}"#,
            r#"{"data":{"tick":{"typed":"subreg:1","named":"subnamed:1"}}}"#,
            r#"{"data":{"tick":{"typed":"subreg:2","named":"subnamed:2"}}}"#,
        ]
    );
    // Attached registry keeps its cache across events: key 1 loads once, key 2 loads once.
    assert_eq!(
        *reg_log.lock().unwrap(),
        vec![
            ("subreg".to_owned(), vec![0]),
            ("subreg".to_owned(), vec![1]),
            ("subreg".to_owned(), vec![2]),
        ]
    );
    assert_eq!(
        *named_log.lock().unwrap(),
        vec![
            ("subnamed".to_owned(), vec![1]),
            ("subnamed".to_owned(), vec![2]),
        ]
    );
}

#[test]
fn subscription_combines_per_event_server_loader_and_registry_via_ctx_loader() {
    let srv_log: BatchLog = Arc::default();
    let mix_reg_log: BatchLog = Arc::default();
    let sl = Arc::clone(&srv_log);
    let mixed_server = Server::builder()
        .sdl(
            "type Query { ok: Boolean } \
             type Subscription { tick: Tick! } \
             type Tick { srv: String! reg: String! }",
        )
        .query("ok", |_| Ok(true))
        .loader_factory(move || {
            DataLoader::new(TaggedLoader {
                tag: "ev-srv".to_owned(),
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
            let loader = ctx.loader::<RegistryLoader>()?;
            Ok(async move { loader.load(id).await?.ok_or_else(missing) })
        })
        .build()
        .expect("mixed_server");

    let mix_reg = Arc::new(
        LoaderRegistry::new().loader(DataLoader::new(RegistryLoader {
            prefix: "ev-reg".to_owned(),
            log: Arc::clone(&mix_reg_log),
        })),
    );
    let mixed_events = artemis_test::block_on(async {
        let mut s = mixed_server
            .subscribe(Request::new("subscription { tick { srv reg } }").loader_registry(mix_reg))
            .await
            .expect("subscribed");
        let mut out = Vec::new();
        while let Some(ev) = s.next().await {
            out.push(ev.to_json_string());
        }
        out
    });
    assert_eq!(
        mixed_events,
        vec![
            r#"{"data":{"tick":{"srv":"ev-srv:1","reg":"ev-reg:1"}}}"#,
            r#"{"data":{"tick":{"srv":"ev-srv:1","reg":"ev-reg:1"}}}"#,
        ]
    );
    assert_eq!(
        *srv_log.lock().unwrap(),
        vec![
            ("ev-srv".to_owned(), vec![1]),
            ("ev-srv".to_owned(), vec![1]),
        ]
    );
    assert_eq!(
        *mix_reg_log.lock().unwrap(),
        vec![("ev-reg".to_owned(), vec![1])]
    );
}
