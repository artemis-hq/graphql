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
