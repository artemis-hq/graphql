//! Server-level integration tests for wrapping instrumentation hooks,
//! `Request::extensions` forwarding, and shared `ServerBuilder::instrumentation`.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use artemis_core::{
    ExecutionResponse, FieldError, FieldWrapContext, FieldWrapper, GraphQLError, Instrumentation,
    NextField, OrderedMap, RequestAction, RequestContext, RequestEndContext, ResolveFuture, Value,
};
use artemis_server::{Request, Server, stream};

struct PersistedLookup {
    docs: RwLock<HashMap<String, String>>,
}

impl Instrumentation for PersistedLookup {
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if !ctx.query().is_empty() {
            return RequestAction::Continue;
        }
        let hash = ctx
            .extensions()
            .get("persistedQuery")
            .and_then(Value::as_object)
            .and_then(|o| o.get("sha256Hash"))
            .and_then(Value::as_str);
        match hash.and_then(|h| self.docs.read().unwrap().get(h).cloned()) {
            Some(doc) => {
                ctx.set_query(doc);
                RequestAction::Continue
            }
            None => RequestAction::Respond(ExecutionResponse::from_errors(vec![
                GraphQLError::new("PersistedQueryNotFound")
                    .with_extension("code", Value::from("PERSISTED_QUERY_NOT_FOUND")),
            ])),
        }
    }
}

struct TagAndGuard;

struct RequestTag(&'static str);

impl FieldWrapper for TagAndGuard {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        if ctx.resolve.field_def.name == "forbidden" {
            return ResolveFuture::err(FieldError::new("nope"));
        }
        next.resolve(ctx)
    }
}

impl Instrumentation for TagAndGuard {
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        ctx.set_state(RequestTag("server-ext"));
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        if let (Some(tag), Some(resp)) = (ctx.state::<RequestTag>(), response) {
            resp.extensions.insert("tag".to_owned(), Value::from(tag.0));
        }
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[tokio::test]
async fn server_forwards_request_extensions_and_runs_wrapping_hooks() {
    let persisted = Arc::new(PersistedLookup {
        docs: RwLock::new(HashMap::from([
            ("h1".to_owned(), "{ echoExt forbidden }".to_owned()),
            ("h_sub".to_owned(), "subscription { nums }".to_owned()),
        ])),
    });

    let server = Server::builder()
        .sdl(
            r"
            type Query { echoExt: String! forbidden: String }
            type Subscription { nums: Int! }
            ",
        )
        .query("echoExt", |ctx| {
            // Ctx::request_extensions() continues to see the original extensions map.
            let hash = ctx
                .request_extensions()
                .and_then(|e| e.get("persistedQuery"))
                .and_then(Value::as_object)
                .and_then(|o| o.get("sha256Hash"))
                .and_then(Value::as_str)
                .unwrap_or("none");
            Ok(hash.to_owned())
        })
        .query("forbidden", |_| Ok(Some("secret".to_owned())))
        .subscription("nums", |_| Ok(stream::iter([1_i64, 2])))
        .instrumentation(persisted)
        .instrumentation(TagAndGuard)
        .build()
        .expect("valid server");

    let mut exts = OrderedMap::new();
    exts.insert(
        "persistedQuery".to_owned(),
        Value::object([("sha256Hash", Value::from("h1"))]),
    );

    let resp = server.execute(Request::new("").extensions(exts)).await;
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("echoExt", Value::from("h1")),
            ("forbidden", Value::Null),
        ]))
    );
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "nope");
    assert_eq!(resp.extensions.get("tag"), Some(&Value::from("server-ext")));

    // Persisted subscription works through `Server::subscribe`.
    let mut sub_exts = OrderedMap::new();
    sub_exts.insert(
        "persistedQuery".to_owned(),
        Value::object([("sha256Hash", Value::from("h_sub"))]),
    );
    let mut sub = server
        .subscribe(Request::new("").extensions(sub_exts))
        .await
        .expect("subscribed");
    assert_eq!(
        sub.next().await.unwrap().data,
        Some(Value::object([("nums", Value::Int(1))]))
    );
    assert_eq!(
        sub.next().await.unwrap().data,
        Some(Value::object([("nums", Value::Int(2))]))
    );
    assert!(sub.next().await.is_none());
}

#[tokio::test]
async fn server_reexports_request_outcome() {
    use artemis_server::RequestOutcome;
    use std::sync::{Arc, Mutex};

    struct OutcomeRecorder(Mutex<Option<String>>);

    impl Instrumentation for OutcomeRecorder {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::REQUEST
        }

        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            let label = match ctx.outcome() {
                RequestOutcome::Executed {
                    operation_name,
                    operation_type,
                } => format!(
                    "executed:{}:{}",
                    operation_type.as_str(),
                    operation_name.unwrap_or("")
                ),
                other => format!("{other:?}"),
            };
            *self.0.lock().unwrap() = Some(label);
        }
    }

    let rec = Arc::new(OutcomeRecorder(Mutex::new(None)));
    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .instrumentation(rec.clone())
        .build()
        .unwrap();

    let resp = server.execute(Request::new("query Check { ok }")).await;
    assert!(resp.is_ok());
    assert_eq!(
        rec.0.lock().unwrap().as_deref(),
        Some("executed:query:Check")
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn request_start_extensions_mut_visible_in_ctx_entity_ctx_and_context_data() {
    use artemis_server::{EntityCtx, FederationMode, Representation};

    struct MutateExtensions;

    impl Instrumentation for MutateExtensions {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::REQUEST
        }

        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            let exts = ctx.extensions_mut();
            exts.insert("injected".to_owned(), Value::from("wf-123"));
            exts.insert("mode".to_owned(), Value::from("normalized"));
            exts.shift_remove("secret");
            RequestAction::Continue
        }
    }

    fn format_exts(exts: Option<&OrderedMap<String, Value>>) -> String {
        let exts = exts.expect("extensions map present");
        let get = |k: &str| exts.get(k).and_then(Value::as_str).unwrap_or("none");
        format!(
            "injected={};mode={};secret={};kept={}",
            get("injected"),
            get("mode"),
            get("secret"),
            get("kept")
        )
    }

    async fn resolve_async_ext(
        ctx: &artemis_server::Ctx<'_>,
    ) -> Result<String, artemis_server::Error> {
        tokio::task::yield_now().await;
        Ok(format_exts(ctx.request_extensions()))
    }

    let server = Server::builder()
        .sdl(
            r#"
            type Query {
                syncExt: String!
                asyncExt: String!
                ctxDataExt: String!
            }
            type Subscription {
                subExt: String!
            }
            type Widget @key(fields: "id") {
                id: ID!
                entityExt: String!
                entityCtxDataExt: String!
            }
            "#,
        )
        .federation(FederationMode::Enabled)
        .incremental_delivery(true)
        .query("syncExt", |ctx| Ok(format_exts(ctx.request_extensions())))
        .query_async_fn("asyncExt", resolve_async_ext)
        .query("ctxDataExt", |ctx| {
            let data = ctx.context_data();
            async move {
                tokio::task::yield_now().await;
                Ok(format_exts(data.request_extensions()))
            }
        })
        .subscription("subExt", |ctx| {
            let sub_seen = format_exts(ctx.request_extensions());
            Ok(stream::iter([sub_seen]))
        })
        .entity_batch("Widget", |ctx: EntityCtx<'_>, reps: Vec<Representation>| {
            let entity_ext = format_exts(ctx.request_extensions());
            let data = ctx.context_data();
            async move {
                tokio::task::yield_now().await;
                let data_ext = format_exts(data.request_extensions());
                Ok(reps
                    .into_iter()
                    .map(|rep| {
                        let id = rep.get("id").cloned().unwrap_or(Value::Null);
                        Ok(Value::object([
                            ("__typename", Value::from("Widget")),
                            ("id", id),
                            ("entityExt", Value::from(entity_ext.clone())),
                            ("entityCtxDataExt", Value::from(data_ext.clone())),
                        ]))
                    })
                    .collect())
            }
        })
        .instrumentation(MutateExtensions)
        .build()
        .expect("valid federated server");

    let expected = "injected=wf-123;mode=normalized;secret=none;kept=orig";
    let make_exts = || {
        let mut exts = OrderedMap::new();
        exts.insert("mode".to_owned(), Value::from("raw"));
        exts.insert("secret".to_owned(), Value::from("drop-me"));
        exts.insert("kept".to_owned(), Value::from("orig"));
        exts
    };

    // 1. Standard execute: sync, async (`OwnedResolveContext`), and `ContextData`.
    let resp = server
        .execute(Request::new("{ syncExt asyncExt ctxDataExt }").extensions(make_exts()))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("syncExt", Value::from(expected)),
            ("asyncExt", Value::from(expected)),
            ("ctxDataExt", Value::from(expected)),
        ]))
    );

    // 2. Federation `_entities`: `EntityCtx::request_extensions` and `EntityCtx::context_data`.
    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("Widget")),
            ("id", Value::from("w1")),
        ])]),
    );
    let ent_resp = server
        .execute(
            Request::new(
                "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Widget { id entityExt entityCtxDataExt } } }",
            )
            .variables(vars)
            .extensions(make_exts()),
        )
        .await;
    assert!(ent_resp.is_ok(), "{:?}", ent_resp.errors);
    assert_eq!(
        ent_resp.data,
        Some(Value::object([(
            "_entities",
            Value::List(vec![Value::object([
                ("id", Value::from("w1")),
                ("entityExt", Value::from(expected)),
                ("entityCtxDataExt", Value::from(expected)),
            ])]),
        )]))
    );

    // 3. Subscription: `Ctx::request_extensions` in subscribe resolver.
    let mut sub = server
        .subscribe(Request::new("subscription { subExt }").extensions(make_exts()))
        .await
        .expect("subscribed");
    assert_eq!(
        sub.next().await.unwrap().data,
        Some(Value::object([("subExt", Value::from(expected))]))
    );

    // 4. Incremental delivery (`@defer`): initial + deferred resolvers both see rewritten extensions.
    let mut inc = server
        .execute_incremental(
            Request::new("{ syncExt ... @defer { asyncExt } }").extensions(make_exts()),
        )
        .await
        .expect("incremental");
    let initial = inc.next().await.unwrap();
    assert_eq!(
        initial.data,
        Some(Value::object([("syncExt", Value::from(expected))]))
    );
    let deferred = inc.next().await.unwrap().to_json_string();
    assert!(
        deferred.contains(expected),
        "deferred payload should see rewritten extensions: {deferred}"
    );
}

#[tokio::test]
async fn optional_instrumentation_none_preserves_fast_path_and_some_respects_ring_order() {
    use artemis_core::{InstrumentationPhases, NextParse, ParseContext, ParseResult};
    use std::sync::Mutex;

    struct SupplierStub;
    impl Instrumentation for SupplierStub {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::NONE
        }
        fn supplies_documents(&self) -> bool {
            true
        }
    }

    #[derive(Default)]
    struct RingProbe {
        tag: &'static str,
        order: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Instrumentation for RingProbe {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            self.order.lock().unwrap().push(self.tag);
            next.run(ctx)
        }
    }

    // Passing `None` to both optional methods with `document_cache(None)` leaves
    // the server completely uninstrumented and does not mark persisted support.
    let bare = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .document_cache(None)
        .optional_outer_instrumentation(None::<SupplierStub>)
        .optional_instrumentation(None::<SupplierStub>)
        .build()
        .expect("valid server");
    assert!(!bare.has_instrumentations());
    assert!(!bare.handles_persisted_requests());

    // Passing `Some(...)` (owned, Arc<T>, Arc<dyn Instrumentation>) preserves
    // outer -> DocumentCache -> inner ring ordering.
    let order = Arc::new(Mutex::new(Vec::new()));
    let outer_arc = Arc::new(RingProbe {
        tag: "outer",
        order: Arc::clone(&order),
    });
    let inner_dyn: Arc<dyn Instrumentation> = Arc::new(RingProbe {
        tag: "inner",
        order: Arc::clone(&order),
    });

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .optional_outer_instrumentation(Some(outer_arc))
        .optional_instrumentation(Some(inner_dyn))
        .build()
        .expect("valid server");
    assert!(server.has_instrumentations());

    // Miss: outer and inner both run wrap_parse.
    assert!(server.execute(Request::new("{ ok }")).await.is_ok());
    assert_eq!(*order.lock().unwrap(), vec!["outer", "inner"]);
    order.lock().unwrap().clear();

    // Hit: outer runs wrap_parse, DocumentCache short-circuits inner.
    assert!(server.execute(Request::new("{ ok }")).await.is_ok());
    assert_eq!(*order.lock().unwrap(), vec!["outer"]);
}

#[tokio::test]
async fn server_exposes_document_cache_hit_to_outer_and_inner_and_distinguishes_apq() {
    use artemis_core::{ApqConfig, ExecuteContext, InstrumentationPhases};
    use std::sync::Mutex;

    #[derive(Default)]
    struct HitTracker {
        end_hits: Mutex<Vec<Option<bool>>>,
        exec_hits: Mutex<Vec<Option<bool>>>,
    }
    impl HitTracker {
        fn take(&self) -> (Vec<Option<bool>>, Vec<Option<bool>>) {
            (
                std::mem::take(&mut *self.end_hits.lock().unwrap()),
                std::mem::take(&mut *self.exec_hits.lock().unwrap()),
            )
        }
    }
    impl Instrumentation for HitTracker {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST | InstrumentationPhases::EXECUTE
        }
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: artemis_core::NextExecute<'a>,
        ) -> artemis_core::ExecuteAction<'a> {
            self.exec_hits
                .lock()
                .unwrap()
                .push(ctx.document_cache_hit());
            artemis_core::ExecuteAction::Continue(ctx, next)
        }
        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.end_hits.lock().unwrap().push(ctx.document_cache_hit());
        }
    }

    // 1. Default server with DocumentCache: miss -> Some(false), hit -> Some(true)
    //    on both outer and inner hooks.
    let outer = Arc::new(HitTracker::default());
    let inner = Arc::new(HitTracker::default());
    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .optional_outer_instrumentation(Some(Arc::clone(&outer)))
        .optional_instrumentation(Some(Arc::clone(&inner)))
        .build()
        .unwrap();

    assert!(server.execute(Request::new("{ ok }")).await.is_ok());
    assert_eq!(outer.take(), (vec![Some(false)], vec![Some(false)]));
    assert_eq!(inner.take(), (vec![Some(false)], vec![Some(false)]));

    assert!(server.execute(Request::new("{ ok }")).await.is_ok());
    assert_eq!(outer.take(), (vec![Some(true)], vec![Some(true)]));
    assert_eq!(inner.take(), (vec![Some(true)], vec![Some(true)]));

    // 2. DocumentCache disabled -> None.
    let no_cache_tracker = Arc::new(HitTracker::default());
    let no_cache_server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .document_cache(None)
        .optional_outer_instrumentation(Some(Arc::clone(&no_cache_tracker)))
        .build()
        .unwrap();
    assert!(
        no_cache_server
            .execute(Request::new("{ ok }"))
            .await
            .is_ok()
    );
    assert_eq!(no_cache_tracker.take(), (vec![None], vec![None]));

    // 3. APQ hit outer to DocumentCache -> None (not conflated with DocumentCache hit).
    let apq_tracker = Arc::new(HitTracker::default());
    let apq_server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .apq(ApqConfig::new())
        .optional_outer_instrumentation(Some(Arc::clone(&apq_tracker)))
        .build()
        .unwrap();
    let q = "{ ok }";
    let exts = super::apq(q);
    assert!(
        apq_server
            .execute(Request::new(q).extensions(exts.clone()))
            .await
            .is_ok()
    );
    assert_eq!(apq_tracker.take(), (vec![Some(false)], vec![Some(false)]));

    // Hash-only APQ hit: served by PersistedOperations before DocumentCache runs.
    assert!(
        apq_server
            .execute(Request::new("").extensions(exts))
            .await
            .is_ok()
    );
    assert_eq!(apq_tracker.take(), (vec![None], vec![None]));
}
