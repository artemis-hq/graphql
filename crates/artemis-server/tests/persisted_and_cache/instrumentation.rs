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
            return ResolveFuture::Ready(Err(FieldError::new("nope")));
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
