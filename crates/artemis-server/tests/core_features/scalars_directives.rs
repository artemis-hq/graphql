//! Custom scalars and schema directive wiring.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use crate::common::{build_err, data, json, run};
use artemis_core::{FieldResolver, ResolveContext, ResolveFuture, ScalarCoercer};
use artemis_server::{
    AsFieldValue, Ctx, DiagnosticCode, DirectiveSite, DirectiveTarget, Error, FieldError,
    FromValue, Id, IntoValue, MapResult, ObjectField, Request, Server, TakeFieldValue, Value,
    codes,
};

// ---------------------------------------------------------------------------
// Custom scalars
// ---------------------------------------------------------------------------

/// `Money`: an amount in cents internally, `"12.34"` on the wire.
fn money_serialize(v: &Value) -> Result<Value, Error> {
    let cents = v
        .as_i64()
        .ok_or_else(|| Error::internal_message("Money must be resolved as cents"))?;
    Ok(Value::String(format!("{}.{:02}", cents / 100, cents % 100)))
}

fn money_parse(v: &Value) -> Result<Value, Error> {
    let invalid =
        || Error::new("Money must be a string like \"12.34\"").with_code(codes::BAD_USER_INPUT);
    let s = v.as_str().ok_or_else(invalid)?;
    let (units, cents) = s.split_once('.').ok_or_else(invalid)?;
    if cents.len() != 2 {
        return Err(invalid());
    }
    let units: i64 = units.parse().map_err(|_| invalid())?;
    let cents: i64 = cents.parse().map_err(|_| invalid())?;
    Ok(Value::Int(units * 100 + cents))
}

/// `Upper`: a hand-written `ScalarCoercer` that upper-cases strings.
struct Upper;

impl ScalarCoercer for Upper {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        value
            .as_str()
            .map(|s| Value::String(s.to_uppercase()))
            .ok_or_else(|| FieldError::new("Upper must be a string"))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        self.serialize(value)
    }
}

fn scalar_server() -> Server {
    Server::builder()
        .sdl(
            r#"
            scalar Money @specifiedBy(url: "https://example.com/money")
            scalar Upper
            type Query {
                price: Money!
                prices: [Money!]!
                double(amount: Money!): Money!
                shout(word: Upper!): String!
                broken: Money
            }
            "#,
        )
        .scalar("Money", money_serialize, money_parse)
        .scalar_impl("Upper", Upper)
        .query("price", |_| Ok(1234))
        .query("prices", |_| Ok(vec![5, 100_000, 99]))
        .query("double", |ctx| Ok(ctx.arg::<i64>("amount")? * 2))
        .query("shout", |ctx| ctx.arg::<String>("word"))
        .query("broken", |_| Ok("not cents"))
        .build()
        .expect("builds")
}

#[test]
fn scalars_serialize_resolver_values() {
    let server = scalar_server();
    assert_eq!(
        data(&server, Request::new("{ price prices }")),
        r#"{"price":"12.34","prices":["0.05","1000.00","0.99"]}"#
    );
}

#[test]
fn scalars_parse_literals_and_variables() {
    let server = scalar_server();
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ double(amount: "1.50") shout(word: "hey") }"#)
        ),
        r#"{"double":"3.00","shout":"HEY"}"#
    );
    assert_eq!(
        data(
            &server,
            Request::new("query($m: Money!) { double(amount: $m) }").variable("m", "0.25")
        ),
        r#"{"double":"0.50"}"#
    );
}

#[test]
fn invalid_scalar_input_is_rejected_with_the_scalar_message() {
    let server = scalar_server();
    let response = run(
        &server,
        Request::new("query($m: Money!) { double(amount: $m) }").variable("m", "1.5"),
    );
    assert_eq!(response.data, None);
    assert!(
        response.errors[0]
            .message
            .contains("Money must be a string like \"12.34\""),
        "{:?}",
        response.errors
    );
}

#[test]
fn scalar_serialization_failures_are_field_errors() {
    let server = scalar_server();
    let response = run(&server, Request::new("{ broken }"));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"broken":null}"#
    );
    // The internal message stays hidden.
    assert!(
        !response.errors[0].message.contains("cents"),
        "{:?}",
        response.errors
    );
}

// ---------------------------------------------------------------------------
// Directive wiring
// ---------------------------------------------------------------------------

const DIRECTIVE_SDL: &str = r#"
    directive @upper on FIELD_DEFINITION
    directive @prefix(with: String!) on FIELD_DEFINITION
    directive @auth(role: String!) on OBJECT | FIELD_DEFINITION

    type Query {
        greeting: String @upper
        motto: String @upper @prefix(with: ">> ")
        account: Account
        about: String @auth(role: "admin")
    }

    type Account @auth(role: "user") {
        name: String @upper
        balance: Int
    }
"#;

#[derive(Clone)]
struct Roles(Vec<&'static str>);

#[allow(clippy::unnecessary_wraps)] // must match the DirectiveWiring signature
fn upper_wiring(
    _: &DirectiveSite<'_>,
    next: Arc<dyn FieldResolver>,
) -> Result<Arc<dyn FieldResolver>, String> {
    Ok(Arc::new(MapResult::new(next, |r| {
        r.map(|v| match v {
            Value::String(s) => Value::String(s.to_uppercase()),
            other => other,
        })
    })))
}

fn prefix_wiring(
    site: &DirectiveSite<'_>,
    next: Arc<dyn FieldResolver>,
) -> Result<Arc<dyn FieldResolver>, String> {
    let prefix: String = site
        .arg("with")
        .map_err(|_| format!("@prefix on {} needs a string `with:`", site.coordinate()))?;
    Ok(Arc::new(MapResult::new(next, move |r| {
        r.map(|v| match v {
            Value::String(s) => Value::String(format!("{prefix}{s}")),
            other => other,
        })
    })))
}

/// Checks the caller's roles before running the wrapped resolver.
struct Authorized {
    role: String,
    next: Arc<dyn FieldResolver>,
}

impl FieldResolver for Authorized {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let allowed = ctx
            .data_opt::<Roles>()
            .is_some_and(|r| r.0.contains(&self.role.as_str()));
        if allowed {
            self.next.resolve(ctx)
        } else {
            ResolveFuture::err(
                FieldError::new(format!("requires role {}", self.role))
                    .with_extension("code", Value::from(codes::FORBIDDEN)),
            )
        }
    }
}

fn auth_wiring(
    site: &DirectiveSite<'_>,
    next: Arc<dyn FieldResolver>,
) -> Result<Arc<dyn FieldResolver>, String> {
    let role = site
        .arg_value("role")
        .and_then(Value::as_str)
        .ok_or("@auth needs role:")?
        .to_owned();
    // Object-level applications wrap outside field-level ones.
    assert!(site.location == DirectiveTarget::Object || site.field.name == "about");
    Ok(Arc::new(Authorized { role, next }))
}

fn directive_server() -> Server {
    Server::builder()
        .sdl(DIRECTIVE_SDL)
        .query("greeting", |_| Ok("hello"))
        .query("motto", |_| Ok("stay curious"))
        .query("about", |_| Ok("secret"))
        .query("account", |_| {
            Ok(Value::object([
                ("name", Value::from("ada")),
                ("balance", Value::Int(10)),
            ]))
        })
        .directive("upper", upper_wiring)
        .directive("prefix", prefix_wiring)
        .directive("auth", auth_wiring)
        .build()
        .expect("builds")
}

#[test]
fn field_directives_wrap_registered_resolvers_in_order() {
    let server = directive_server();
    // `@upper @prefix`: upper wraps first, prefix wraps upper.
    assert_eq!(
        data(&server, Request::new("{ greeting motto }")),
        r#"{"greeting":"HELLO","motto":">> STAY CURIOUS"}"#
    );
}

#[test]
fn object_directives_apply_to_every_field_including_property_fields() {
    let server = directive_server();
    assert_eq!(
        data(
            &server,
            Request::new("{ account { name balance } }").data(Roles(vec!["user"]))
        ),
        r#"{"account":{"name":"ADA","balance":10}}"#
    );
    assert_eq!(
        json(&server, "{ account { balance } about }"),
        concat!(
            r#"{"errors":[{"message":"requires role user","locations":[{"line":1,"column":13}],"path":["account","balance"],"extensions":{"code":"FORBIDDEN"}},"#,
            r#"{"message":"requires role admin","locations":[{"line":1,"column":23}],"path":["about"],"extensions":{"code":"FORBIDDEN"}}],"#,
            r#""data":{"account":{"balance":null},"about":null}}"#
        )
    );
}

#[test]
fn wirings_can_reject_sites_at_startup() {
    let err = Server::builder()
        .sdl("directive @prefix(with: String) on FIELD_DEFINITION type Query { a: String @prefix b: String @prefix(with: \"x\") }")
        .query("a", |_| Ok("a"))
        .query("b", |_| Ok("b"))
        .directive("prefix", prefix_wiring)
        .build()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].coordinate.as_deref(),
        Some("@prefix on Query.a")
    );
    assert!(err.diagnostics[0].message.contains("needs a string"));
}

#[derive(Clone, Default)]
struct EventLog(Arc<Mutex<Vec<String>>>);

impl EventLog {
    fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct SyncNormalizeArg {
    arg_name: String,
    inner: Arc<dyn FieldResolver>,
}

impl SyncNormalizeArg {
    fn rewrite_args(&self, ctx: &ResolveContext<'_>) -> artemis_core::OrderedMap<String, Value> {
        let mut rewritten = ctx.arguments.clone();
        if let Some(s) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
            rewritten.insert(self.arg_name.clone(), Value::from(s.trim().to_uppercase()));
        }
        rewritten
    }
}

impl FieldResolver for SyncNormalizeArg {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let rewritten = self.rewrite_args(&ctx);
        if let Some(fut) = self
            .inner
            .resolve_detached_borrowed(ctx.with_arguments(&rewritten))
        {
            return fut;
        }
        ResolveFuture::pending(
            async move { self.inner.resolve(ctx.with_arguments(&rewritten)).await },
        )
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let rewritten = self.rewrite_args(&ctx);
        self.inner
            .resolve_detached_borrowed(ctx.with_arguments(&rewritten))
    }
}

struct AsyncSkuRewriter {
    arg_name: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for AsyncSkuRewriter {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending(async move {
            YieldOnce(false).await;
            let mut rewritten = ctx.arguments.clone();
            if let Some(display_sku) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
                let internal = display_sku
                    .strip_prefix("DISPLAY-")
                    .map_or_else(|| display_sku.to_owned(), |rest| format!("INTERNAL-{rest}"));
                if let Some(log) = ctx.data_opt::<EventLog>() {
                    log.push(format!("sku:{}={internal}", self.arg_name));
                }
                rewritten.insert(self.arg_name.clone(), Value::from(internal));
            }
            self.inner.resolve(ctx.with_arguments(&rewritten)).await
        })
    }
}

struct AsyncStructUpdateSkuRewriter {
    arg_name: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for AsyncStructUpdateSkuRewriter {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending(async move {
            YieldOnce(false).await;
            let mut rewritten = ctx.arguments.clone();
            if let Some(display_sku) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
                let internal = format!("STRUCT-{display_sku}");
                rewritten.insert(self.arg_name.clone(), Value::from(internal));
            }
            let next_ctx = ResolveContext {
                arguments: &rewritten,
                ..ctx
            };
            self.inner.resolve(next_ctx).await
        })
    }
}

struct AppendArgField {
    arg_name: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for AppendArgField {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let arg = ctx
            .arg_value(&self.arg_name)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        self.inner.resolve(ctx).map_value(move |res| {
            res.map(|v| match v {
                Value::String(s) => Value::String(format!("{s}[{arg}]")),
                other => other,
            })
        })
    }
}

async fn async_lookup(ctx: &Ctx<'_>) -> Result<String, Error> {
    let code = ctx.arg_ref::<&str>("code")?;
    YieldOnce(false).await;
    Ok(format!("async:{code}"))
}

fn arg_name_for(site: &DirectiveSite<'_>, dir: &str) -> Result<String, String> {
    site.argument
        .filter(|_| site.location == DirectiveTarget::ArgumentDefinition)
        .map(|arg| arg.name.clone())
        .ok_or_else(|| format!("@{dir} requires ARGUMENT_DEFINITION: {}", site.coordinate()))
}

#[test]
fn argument_directives_rewrite_args_sync_and_async_for_custom_and_property_resolvers() {
    let sdl = r#"
        directive @normalize on ARGUMENT_DEFINITION
        directive @sku on ARGUMENT_DEFINITION
        directive @structSku on ARGUMENT_DEFINITION
        directive @appendArg(name: String!) on FIELD_DEFINITION

        type Query {
            syncLookup(code: String! @normalize): String!
            asyncLookup(code: String! @normalize): String!
            productExperience(displaySku: String! @sku): String!
            structUpdateExperience(displaySku: String! @structSku): String!
            product: Product!
        }

        type Product {
            plainSkuProp(displaySku: String! @sku): String!
            normalizedSummary(tag: String! @normalize): String! @appendArg(name: "tag")
            asyncSummary(displaySku: String! @sku): String! @appendArg(name: "displaySku")
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .directive("normalize", |site: &DirectiveSite<'_>, inner| {
            let arg_name = arg_name_for(site, "normalize")?;
            Ok(Arc::new(SyncNormalizeArg { arg_name, inner }) as Arc<dyn FieldResolver>)
        })
        .directive("sku", |site: &DirectiveSite<'_>, inner| {
            let arg_name = arg_name_for(site, "sku")?;
            Ok(Arc::new(AsyncSkuRewriter { arg_name, inner }) as Arc<dyn FieldResolver>)
        })
        .directive("structSku", |site: &DirectiveSite<'_>, inner| {
            let arg_name = arg_name_for(site, "structSku")?;
            Ok(Arc::new(AsyncStructUpdateSkuRewriter { arg_name, inner })
                as Arc<dyn FieldResolver>)
        })
        .directive("appendArg", |site: &DirectiveSite<'_>, inner| {
            let arg_name: String = site.arg("name").map_err(|e| e.to_string())?;
            Ok(Arc::new(AppendArgField { arg_name, inner }) as Arc<dyn FieldResolver>)
        })
        .query("syncLookup", |ctx| ctx.arg::<String>("code"))
        .query_async_fn("asyncLookup", async_lookup)
        .query("productExperience", |ctx| {
            let sku: String = ctx.arg("displaySku")?;
            Ok(async move {
                YieldOnce(false).await;
                Ok(format!("exp:{sku}"))
            })
        })
        .query("structUpdateExperience", |ctx| {
            ctx.arg::<String>("displaySku")
        })
        .query("product", |_| {
            Ok(Value::object([
                ("plainSkuProp", Value::from("from-parent")),
                ("normalizedSummary", Value::from("item")),
                ("asyncSummary", Value::from("item")),
            ]))
        })
        .property_field("Product", "plainSkuProp")
        .property_field("Product", "normalizedSummary")
        .property_field("Product", "asyncSummary")
        .build()
        .expect("builds");

    let log = EventLog::default();
    let resp = data(
        &server,
        Request::new(
            r#"{
                syncLookup(code: "  abc-1  ")
                asyncLookup(code: "  xyz-2  ")
                productExperience(displaySku: "DISPLAY-42")
                structUpdateExperience(displaySku: "99")
                product {
                    plainSkuProp(displaySku: "DISPLAY-7")
                    normalizedSummary(tag: "  sale  ")
                    asyncSummary(displaySku: "DISPLAY-8")
                }
            }"#,
        )
        .data(log.clone()),
    );
    assert_eq!(
        resp,
        concat!(
            r#"{"syncLookup":"ABC-1","asyncLookup":"async:XYZ-2","productExperience":"exp:INTERNAL-42","structUpdateExperience":"STRUCT-99","#,
            r#""product":{"plainSkuProp":"from-parent","normalizedSummary":"item[SALE]","asyncSummary":"item[INTERNAL-8]"}}"#,
        )
    );
    let events = log.take();
    assert!(
        events.contains(&"sku:displaySku=INTERNAL-7".to_owned()),
        "expected PropertyResolver-backed field to run @sku wrapper: {events:?}"
    );
}

struct TransformArg {
    arg_name: String,
    tag: String,
    prefix: Option<String>,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for TransformArg {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        if let Some(log) = ctx.data_opt::<EventLog>() {
            log.push(format!("{}:{}", self.tag, self.arg_name));
        }
        let mut rewritten = ctx.arguments.clone();
        if let Some(val) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
            let next = match &self.prefix {
                Some(p) => format!("{p}{val}"),
                None => val.trim().to_owned(),
            };
            rewritten.insert(self.arg_name.clone(), Value::from(next));
        }
        if let Some(fut) = self
            .inner
            .resolve_detached_borrowed(ctx.with_arguments(&rewritten))
        {
            return fut;
        }
        ResolveFuture::pending(
            async move { self.inner.resolve(ctx.with_arguments(&rewritten)).await },
        )
    }
}

#[test]
fn multiple_argument_directives_on_different_arguments_and_same_argument() {
    let sdl = r#"
        directive @trim on ARGUMENT_DEFINITION
        directive @prefixArg(with: String!) on ARGUMENT_DEFINITION

        type Query {
            combine(
                first: String! @trim @prefixArg(with: "A:")
                second: String! @trim @prefixArg(with: "B:")
                untouched: String!
            ): String!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .directive("trim", |site: &DirectiveSite<'_>, inner| {
            let arg = site.argument.expect("argument site");
            Ok(Arc::new(TransformArg {
                arg_name: arg.name.clone(),
                tag: "trim".to_owned(),
                prefix: None,
                inner,
            }) as Arc<dyn FieldResolver>)
        })
        .directive("prefixArg", |site: &DirectiveSite<'_>, inner| {
            let arg = site.argument.expect("argument site");
            let prefix: String = site.arg("with").map_err(|e| e.to_string())?;
            Ok(Arc::new(TransformArg {
                arg_name: arg.name.clone(),
                tag: "prefix".to_owned(),
                prefix: Some(prefix),
                inner,
            }) as Arc<dyn FieldResolver>)
        })
        .query("combine", |ctx| {
            let first: String = ctx.arg("first")?;
            let second: String = ctx.arg("second")?;
            let untouched: String = ctx.arg("untouched")?;
            Ok(format!("{first}|{second}|{untouched}"))
        })
        .build()
        .expect("builds");

    let log = EventLog::default();
    let out = data(
        &server,
        Request::new(
            r#"{ combine(first: "  hello  ", second: "  world  ", untouched: "  keep  ") }"#,
        )
        .data(log.clone()),
    );
    assert_eq!(out, r#"{"combine":"A:hello|B:world|  keep  "}"#);
    assert_eq!(
        log.take(),
        vec!["trim:first", "prefix:first", "trim:second", "prefix:second"]
    );
}

struct TraceWrapper {
    label: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for TraceWrapper {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        if let Some(log) = ctx.data_opt::<EventLog>() {
            log.push(format!("enter:{}", self.label));
        }
        let label = self.label.clone();
        let log = ctx.data_opt::<EventLog>().cloned();
        match self.inner.resolve(ctx).into_step() {
            artemis_core::ResolveStep::Ready(res) => {
                if let Some(log) = log {
                    log.push(format!("exit:{label}"));
                }
                ResolveFuture::ready(res)
            }
            artemis_core::ResolveStep::Pending(fut) => ResolveFuture::pending(async move {
                let res = fut.await;
                if let Some(log) = log {
                    log.push(format!("exit:{label}"));
                }
                res
            }),
        }
    }
}

struct RewriteArgTo {
    arg_name: String,
    to: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for RewriteArgTo {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let mut rewritten = ctx.arguments.clone();
        rewritten.insert(self.arg_name.clone(), Value::from(self.to.as_str()));
        ResolveFuture::pending(
            async move { self.inner.resolve(ctx.with_arguments(&rewritten)).await },
        )
    }
}

struct RecordFieldArgs {
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for RecordFieldArgs {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        if let Some(log) = ctx.data_opt::<EventLog>() {
            let a = ctx.arg_value("a").and_then(Value::as_str).unwrap_or("");
            let b = ctx.arg_value("b").and_then(Value::as_str).unwrap_or("");
            log.push(format!("field-saw:{a},{b}"));
        }
        self.inner.resolve(ctx)
    }
}

type RecordedSites = Vec<(DirectiveTarget, Option<String>, String)>;

fn build_composition_server() -> (Server, Arc<Mutex<RecordedSites>>) {
    let sdl = r#"
        directive @auth(role: String!) on OBJECT | FIELD_DEFINITION
        directive @trace(label: String!) on OBJECT | ARGUMENT_DEFINITION | FIELD_DEFINITION
        directive @rewriteArg(to: String!) on ARGUMENT_DEFINITION
        directive @recordArg on FIELD_DEFINITION

        type Query {
            box: Box!
        }

        type Box @trace(label: "obj") @auth(role: "user") {
            inspect(
                a: String! @trace(label: "arg:a") @rewriteArg(to: "A")
                b: String! @trace(label: "arg:b") @rewriteArg(to: "B")
            ): String! @recordArg @trace(label: "field")
        }
    "#;

    let wired_sites: Arc<Mutex<RecordedSites>> = Arc::new(Mutex::new(Vec::new()));
    let wired_sites_trace = Arc::clone(&wired_sites);

    let server = Server::builder()
        .sdl(sdl)
        .directive("auth", |site: &DirectiveSite<'_>, next| {
            assert_eq!(site.location, DirectiveTarget::Object);
            assert!(site.argument.is_none());
            let role = site
                .arg_value("role")
                .and_then(Value::as_str)
                .ok_or("@auth needs role:")?
                .to_owned();
            Ok(Arc::new(Authorized { role, next }) as Arc<dyn FieldResolver>)
        })
        .directive("trace", move |site: &DirectiveSite<'_>, inner| {
            let label: String = site.arg("label").map_err(|e| e.to_string())?;
            wired_sites_trace.lock().unwrap().push((
                site.location,
                site.argument.map(|a| a.name.clone()),
                site.coordinate(),
            ));
            Ok(Arc::new(TraceWrapper { label, inner }) as Arc<dyn FieldResolver>)
        })
        .directive("rewriteArg", |site: &DirectiveSite<'_>, inner| {
            assert_eq!(site.location, DirectiveTarget::ArgumentDefinition);
            let arg = site.argument.expect("argument site");
            let to: String = site.arg("to").map_err(|e| e.to_string())?;
            Ok(Arc::new(RewriteArgTo {
                arg_name: arg.name.clone(),
                to,
                inner,
            }) as Arc<dyn FieldResolver>)
        })
        .directive("recordArg", |site: &DirectiveSite<'_>, inner| {
            assert_eq!(site.location, DirectiveTarget::FieldDefinition);
            assert!(site.argument.is_none());
            Ok(Arc::new(RecordFieldArgs { inner }) as Arc<dyn FieldResolver>)
        })
        .query("box", |_| Ok(Value::object::<&str>([])))
        .resolver("Box", "inspect", |ctx| {
            let a: String = ctx.arg("a")?;
            let b: String = ctx.arg("b")?;
            if let Some(log) = ctx.data_opt::<EventLog>() {
                log.push(format!("resolver:{a},{b}"));
            }
            Ok(format!("{a}+{b}"))
        })
        .build()
        .expect("builds");

    (server, wired_sites)
}

#[test]
fn object_argument_and_field_directives_compose_in_documented_order() {
    let (server, wired_sites) = build_composition_server();

    assert_eq!(
        *wired_sites.lock().unwrap(),
        vec![
            (
                DirectiveTarget::FieldDefinition,
                None,
                "Box.inspect".to_owned()
            ),
            (
                DirectiveTarget::ArgumentDefinition,
                Some("b".to_owned()),
                "Box.inspect(b:)".to_owned(),
            ),
            (
                DirectiveTarget::ArgumentDefinition,
                Some("a".to_owned()),
                "Box.inspect(a:)".to_owned(),
            ),
            (DirectiveTarget::Object, None, "Box.inspect".to_owned()),
        ]
    );

    // Authorized caller: entry runs Object -> Argument(a, then b) -> Field -> FieldResolver.
    let log = EventLog::default();
    let ok = data(
        &server,
        Request::new(r#"{ box { inspect(a: "raw-a", b: "raw-b") } }"#)
            .data(Roles(vec!["user"]))
            .data(log.clone()),
    );
    assert_eq!(ok, r#"{"box":{"inspect":"A+B"}}"#);
    assert_eq!(
        log.take(),
        vec![
            "enter:obj",
            "enter:arg:a",
            "enter:arg:b",
            "enter:field",
            "field-saw:A,B",
            "resolver:A,B",
            "exit:field",
            "exit:arg:b",
            "exit:arg:a",
            "exit:obj",
        ]
    );

    // Unauthorized caller: outer Object @auth short-circuits before any arg or field logic runs.
    let denied_log = EventLog::default();
    let denied = run(
        &server,
        Request::new(r#"{ box { inspect(a: "raw-a", b: "raw-b") } }"#).data(denied_log.clone()),
    );
    assert_eq!(denied.errors.len(), 1, "{:?}", denied.errors);
    assert_eq!(denied.errors[0].message, "requires role user");
    assert_eq!(denied_log.take(), Vec::<String>::new());
}

#[test]
fn argument_directives_see_coerced_defaults_variables_and_absent_args() {
    let server = Server::builder()
        .sdl(
            r#"
            directive @normalize on ARGUMENT_DEFINITION
            type Query {
                lookup(code: String = "  dflt  " @normalize, extra: String @normalize): String!
            }
            "#,
        )
        .directive("normalize", |site: &DirectiveSite<'_>, inner| {
            let arg_name = arg_name_for(site, "normalize")?;
            Ok(Arc::new(SyncNormalizeArg { arg_name, inner }) as Arc<dyn FieldResolver>)
        })
        .query("lookup", |ctx| {
            let code: Option<String> = ctx.arg("code")?;
            let extra: Option<String> = ctx.arg("extra")?;
            Ok(format!("{code:?}|{extra:?}"))
        })
        .build()
        .expect("builds");

    // Default value applies before the wrapper; an absent nullable argument
    // stays absent (the wrapper does not invent it).
    assert_eq!(
        data(&server, Request::new("{ lookup }")),
        r#"{"lookup":"Some(\"DFLT\")|None"}"#
    );
    // Variables are coerced into `ctx.arguments` before the wrapper runs.
    assert_eq!(
        data(
            &server,
            Request::new(r"query($c: String, $e: String) { lookup(code: $c, extra: $e) }")
                .variables(artemis_core::OrderedMap::from_iter([
                    ("c".to_owned(), Value::from(" var ")),
                    ("e".to_owned(), Value::from(" x ")),
                ])),
        ),
        r#"{"lookup":"Some(\"VAR\")|Some(\"X\")"}"#
    );
    // Explicit null passes through untouched.
    assert_eq!(
        data(&server, Request::new("{ lookup(code: null) }")),
        r#"{"lookup":"None|None"}"#
    );
}

#[test]
fn argument_directive_wiring_failure_reports_diagnostic_with_arg_coordinate() {
    let err = build_err(
        Server::builder()
            .sdl(
                r"
                directive @sku on ARGUMENT_DEFINITION
                type Query {
                    product(count: Int! @sku, code: String! @sku): String!
                }
                ",
            )
            .query("product", |_| Ok("ok"))
            .directive("sku", |site: &DirectiveSite<'_>, inner| {
                let arg = site
                    .argument
                    .filter(|_| site.location == DirectiveTarget::ArgumentDefinition)
                    .ok_or_else(|| format!("@sku on {} requires an argument", site.coordinate()))?;
                if arg.ty.type_name() != "String" {
                    return Err(format!(
                        "@sku on {} requires String argument, got {}",
                        site.coordinate(),
                        arg.ty
                    ));
                }
                Ok(inner)
            }),
    );

    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].code,
        DiagnosticCode::DirectiveWiringFailed
    );
    assert_eq!(err.diagnostics[0].code.as_str(), "DIRECTIVE_WIRING_FAILED");
    assert_eq!(
        err.diagnostics[0].coordinate.as_deref(),
        Some("@sku on Query.product(count:)")
    );
    assert!(
        err.diagnostics[0]
            .message
            .contains("requires String argument, got Int!"),
        "{}",
        err.diagnostics[0].message
    );
}

#[test]
fn id_and_int_scalar_conversions_and_range_errors() {
    // `Id` conversions: String and Int inputs, zero-copy AsFieldValue / TakeFieldValue, Borrow<str>.
    assert_eq!(
        Id::from_value(&Value::String("abc".into())).unwrap(),
        Id::from("abc")
    );
    assert_eq!(Id::from_value(&Value::Int(42)).unwrap(), Id::from("42"));
    assert_eq!(
        Id::from_value(&Value::Boolean(true))
            .unwrap_err()
            .to_string(),
        "expected ID, found Boolean"
    );
    let mut id = Id::from("xyz");
    assert!(matches!(id.as_field_value(), ObjectField::Str("xyz")));
    assert_eq!(id.take_field_value(), Value::String("xyz".into()));
    assert_eq!(Id::from(7_u32).into_value(), Value::String("7".into()));
    let mut map = std::collections::HashMap::new();
    map.insert(Id::from("k1"), 1);
    assert_eq!(map.get("k1"), Some(&1));

    // All five `Int` types (`i32`, `i64`, `u32`, `u64`, `usize`) share identical range errors.
    let server = Server::builder()
        .sdl(
            "
            type Query {
                echoId(id: ID!): ID!
                inI32(n: Int!): Int!
                inI64(n: Int!): Int!
                inU32(n: Int!): Int!
                inU64(n: Int!): Int!
                inUsize(n: Int!): Int!
                outI64: Int
                outU32: Int
                outU64: Int
                outUsize: Int
            }
            ",
        )
        .query("echoId", |ctx| ctx.arg::<Id>("id"))
        .query("inI32", |ctx| ctx.arg::<i32>("n"))
        .query("inI64", |ctx| ctx.arg::<i64>("n"))
        .query("inU32", |ctx| ctx.arg::<u32>("n"))
        .query("inU64", |ctx| ctx.arg::<u64>("n"))
        .query("inUsize", |ctx| ctx.arg::<usize>("n"))
        .query("outI64", |_| Ok(i64::from(i32::MAX) + 1))
        .query("outU32", |_| {
            Ok(u32::try_from(i64::from(i32::MAX) + 1).unwrap())
        })
        .query("outU64", |_| {
            Ok(u64::try_from(i64::from(i32::MAX) + 1).unwrap())
        })
        .query("outUsize", |_| {
            Ok(usize::try_from(i64::from(i32::MAX) + 1).unwrap())
        })
        .build()
        .expect("builds");

    assert_eq!(
        data(
            &server,
            Request::new(
                "{ echoId(id: 99) inI32(n: -5) inI64(n: -5) inU32(n: 5) inU64(n: 5) inUsize(n: 5) }",
            )
        ),
        r#"{"echoId":"99","inI32":-5,"inI64":-5,"inU32":5,"inU64":5,"inUsize":5}"#
    );

    // Negative `Int` fails identically for `u32`, `u64`, and `usize`.
    for field in ["inU32", "inU64", "inUsize"] {
        let resp = run(&server, Request::new(format!("{{ {field}(n: -1) }}")));
        assert_eq!(
            resp.errors[0].message, "argument \"n\": expected non-negative Int, found Int",
            "{field}"
        );
    }

    // Out-of-range outputs (> i32::MAX) fail identically for `i64`, `u32`, `u64`, and `usize`.
    let expected_overflow = "Int cannot represent non 32-bit signed integer value: 2147483648";
    for field in ["outI64", "outU32", "outU64", "outUsize"] {
        let resp = run(&server, Request::new(format!("{{ {field} }}")));
        assert_eq!(resp.errors[0].message, expected_overflow, "{field}");
    }
}

// ---------------------------------------------------------------------------
// Conditional custom scalar registration (`scalar_if_declared` / `scalar_impl_if_declared`)
// ---------------------------------------------------------------------------

struct Lower;

impl ScalarCoercer for Lower {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        value
            .as_str()
            .map(|s| Value::String(s.to_lowercase()))
            .ok_or_else(|| FieldError::new("Lower must be a string"))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        self.serialize(value)
    }
}

#[test]
fn scalar_if_declared_skips_absent_and_installs_present_scalars() {
    let strict = artemis_server::Requirements {
        scalars: true,
        ..artemis_server::Requirements::default()
    };

    // Absent scalars are silently skipped; declared scalars install and satisfy Requirements::scalars.
    let server = Server::builder()
        .sdl(
            r"
            scalar Money
            scalar Upper
            type Query {
                price: Money!
                double(amount: Money!): Money!
                shout(word: Upper!): String!
            }
            ",
        )
        .requirements(strict)
        .scalar_if_declared("Money", money_serialize, money_parse)
        .scalar_impl_if_declared("Upper", Upper)
        .scalar_if_declared("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .scalar_impl_if_declared("UnusedLower", Lower)
        .query("price", |_| Ok(500))
        .query("double", |ctx| Ok(ctx.arg::<i64>("amount")? * 2))
        .query("shout", |ctx| ctx.arg::<String>("word"))
        .build()
        .expect("builds with absent conditional scalars skipped");

    assert_eq!(
        data(
            &server,
            Request::new(r#"{ price double(amount: "2.25") shout(word: "ok") }"#)
        ),
        r#"{"price":"5.00","double":"4.50","shout":"OK"}"#
    );

    // Schema declaring NO custom scalars still builds when only conditional scalars are registered.
    let plain = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .requirements(strict)
        .scalar_if_declared("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .scalar_impl_if_declared("Upper", Upper)
        .query("ok", |_| Ok(true))
        .build()
        .expect("builds with all conditional scalars skipped");
    assert_eq!(data(&plain, Request::new("{ ok }")), r#"{"ok":true}"#);
}

#[test]
fn scalar_if_declared_works_in_federated_subgraphs() {
    let strict = artemis_server::Requirements {
        scalars: true,
        ..artemis_server::Requirements::default()
    };

    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.11", import: ["@key"])
            scalar Upper
            type Query {
                shout(word: Upper!): String!
            }
            type Product @key(fields: "id") {
                id: ID!
                code: Upper!
            }
            "#,
        )
        .requirements(strict)
        .scalar_impl_if_declared("Upper", Upper)
        .scalar_if_declared("UnusedDateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .query("shout", |ctx| ctx.arg::<String>("word"))
        .entity_from_representation("Product")
        .build()
        .expect("federated v2.11 subgraph builds with conditional scalars");

    assert!(server.is_federated());
    assert_eq!(
        data(&server, Request::new(r#"{ shout(word: "fed") }"#)),
        r#"{"shout":"FED"}"#
    );
}

#[test]
fn scalar_if_declared_rejects_builtins_and_non_scalar_types() {
    let sdl = r"
        type Query { ok: Boolean! }
        type DateTime { iso: String! }
        enum Status { OPEN }
        input Filter { q: String }
    ";

    let err = build_err(
        Server::builder()
            .sdl(sdl)
            .query("ok", |_| Ok(true))
            .scalar_if_declared("String", |v| Ok(v.clone()), |v| Ok(v.clone()))
            .scalar_impl_if_declared("ID", Upper)
            .scalar_if_declared("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
            .scalar_impl_if_declared("Status", Upper)
            .scalar_if_declared("Filter", |v| Ok(v.clone()), |v| Ok(v.clone())),
    );
    let pairs: Vec<_> = err
        .diagnostics
        .iter()
        .map(|d| (d.code, d.coordinate.clone()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            (DiagnosticCode::NotACustomScalar, Some("String".to_owned())),
            (DiagnosticCode::NotACustomScalar, Some("ID".to_owned())),
            (
                DiagnosticCode::NotACustomScalar,
                Some("DateTime".to_owned())
            ),
            (DiagnosticCode::NotACustomScalar, Some("Status".to_owned())),
            (DiagnosticCode::NotACustomScalar, Some("Filter".to_owned())),
        ]
    );
    assert!(err.diagnostics[0].message.contains("built-in"));
    assert!(err.diagnostics[1].message.contains("built-in"));
    assert!(err.diagnostics[2].message.contains("not a scalar"));
    assert!(err.diagnostics[3].message.contains("not a scalar"));
    assert!(err.diagnostics[4].message.contains("not a scalar"));
}

#[test]
fn scalar_precedence_required_overrides_if_declared_in_either_order() {
    let sdl = "scalar Tag type Query { tag(x: Tag!): Tag! }";

    // Platform registers IfDeclared (Lower) first, subgraph overrides with Required (Upper).
    let server_if_then_req = Server::builder()
        .sdl(sdl)
        .scalar_impl_if_declared("Tag", Lower)
        .scalar_impl("Tag", Upper)
        .query("tag", |ctx| ctx.arg::<String>("x"))
        .build()
        .expect("Required overrides IfDeclared");
    assert_eq!(
        data(&server_if_then_req, Request::new(r#"{ tag(x: "AbC") }"#)),
        r#"{"tag":"ABC"}"#
    );

    // Subgraph registers Required (Upper) first, platform registers IfDeclared (Lower) afterward.
    let server_req_then_if = Server::builder()
        .sdl(sdl)
        .scalar_impl("Tag", Upper)
        .scalar_impl_if_declared("Tag", Lower)
        .query("tag", |ctx| ctx.arg::<String>("x"))
        .build()
        .expect("Required retains precedence over later IfDeclared");
    assert_eq!(
        data(&server_req_then_if, Request::new(r#"{ tag(x: "AbC") }"#)),
        r#"{"tag":"ABC"}"#
    );

    // Mixed closure / impl forms: the closure-based Required coercer is the one
    // installed, for both input parsing and output serialization, in either order.
    let tag_hash = |v: &Value| {
        Ok(Value::from(format!(
            "#{}",
            v.as_str().unwrap_or_default().trim_start_matches('#')
        )))
    };
    for reversed in [false, true] {
        let mut builder = Server::builder()
            .sdl(sdl)
            .query("tag", |ctx| ctx.arg::<String>("x"));
        if reversed {
            builder = builder
                .scalar("Tag", tag_hash, tag_hash)
                .scalar_impl_if_declared("Tag", Upper);
        } else {
            builder = builder
                .scalar_impl_if_declared("Tag", Upper)
                .scalar("Tag", tag_hash, tag_hash);
        }
        let server = builder
            .build()
            .expect("closure Required overrides impl IfDeclared");
        assert_eq!(
            data(&server, Request::new(r#"{ tag(x: "AbC") }"#)),
            r##"{"tag":"#AbC"}"##,
            "reversed={reversed}"
        );
    }

    // When Required + IfDeclared are both registered for an ABSENT scalar, Required wins and errors.
    for reversed in [false, true] {
        let mut builder = Server::builder()
            .sdl("type Query { ok: Boolean! }")
            .query("ok", |_| Ok(true));
        if reversed {
            builder = builder
                .scalar_impl("Missing", Upper)
                .scalar_impl_if_declared("Missing", Lower);
        } else {
            builder = builder
                .scalar_impl_if_declared("Missing", Lower)
                .scalar_impl("Missing", Upper);
        }
        let err = build_err(builder);
        assert_eq!(err.diagnostics.len(), 1, "{err}");
        assert_eq!(err.diagnostics[0].code, DiagnosticCode::NotACustomScalar);
        assert_eq!(err.diagnostics[0].coordinate.as_deref(), Some("Missing"));
    }
}

#[test]
fn scalar_duplicate_same_mode_emits_duplicate_scalar() {
    // Duplicate IfDeclared on declared scalar and on absent scalar both emit DuplicateScalar.
    let err = build_err(
        Server::builder()
            .sdl("scalar Tag type Query { ok: Boolean! }")
            .query("ok", |_| Ok(true))
            .scalar_impl_if_declared("Tag", Upper)
            .scalar_impl_if_declared("Tag", Lower)
            .scalar_if_declared("Absent", |v| Ok(v.clone()), |v| Ok(v.clone()))
            .scalar_if_declared("Absent", |v| Ok(v.clone()), |v| Ok(v.clone())),
    );
    let pairs: Vec<_> = err
        .diagnostics
        .iter()
        .map(|d| (d.code, d.coordinate.clone()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            (DiagnosticCode::DuplicateScalar, Some("Tag".to_owned())),
            (DiagnosticCode::DuplicateScalar, Some("Absent".to_owned())),
        ]
    );

    // Hostile triple sequences still emit a single DuplicateScalar per scalar name.
    let err_triple = build_err(
        Server::builder()
            .sdl("scalar A scalar B type Query { ok: Boolean! }")
            .query("ok", |_| Ok(true))
            .scalar_impl_if_declared("A", Lower)
            .scalar_impl("A", Upper)
            .scalar_impl("A", Upper)
            .scalar_impl("B", Upper)
            .scalar_impl_if_declared("B", Lower)
            .scalar_impl_if_declared("B", Lower),
    );
    let triple_pairs: Vec<_> = err_triple
        .diagnostics
        .iter()
        .map(|d| (d.code, d.coordinate.clone()))
        .collect();
    assert_eq!(
        triple_pairs,
        vec![
            (DiagnosticCode::DuplicateScalar, Some("A".to_owned())),
            (DiagnosticCode::DuplicateScalar, Some("B".to_owned())),
        ]
    );
}

#[test]
fn json_coercer_handles_literals_variables_and_rejects_enum_literals() {
    use artemis_server::JsonCoercer;

    let server = Server::builder()
        .sdl("scalar JSON type Query { echo(v: JSON!): JSON! }")
        .scalar_impl("JSON", JsonCoercer)
        .query("echo", |ctx| ctx.arg::<Value>("v"))
        .build()
        .expect("builds");

    // Inline GraphQL literal with nested object, list, int, float, bool, string, null.
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ echo(v: { a: 1, b: [true, "hi", null, 2.5] }) }"#)
        ),
        r#"{"echo":{"a":1,"b":[true,"hi",null,2.5]}}"#
    );

    // Variable input.
    let vars = artemis_core::OrderedMap::from_iter([(
        "v".to_owned(),
        artemis_core::json::parse(r#"{"nested":[1,2,3]}"#).unwrap(),
    )]);
    assert_eq!(
        data(
            &server,
            Request::new("query($v: JSON!) { echo(v: $v) }").variables(vars)
        ),
        r#"{"echo":{"nested":[1,2,3]}}"#
    );

    // GraphQL enum literal is rejected by JsonCoercer::parse_literal.
    let resp = run(&server, Request::new("{ echo(v: NOT_JSON) }"));
    assert!(
        !resp.errors.is_empty() && resp.errors[0].message.contains("enum"),
        "expected enum rejection, got: {:?}",
        resp.errors
    );
}

#[cfg(feature = "serde-json")]
#[test]
fn serde_json_value_scalar_with_json_coercer_round_trips_end_to_end() {
    use artemis_schema_first::{Scalar, SimpleObject};
    use artemis_server::JsonCoercer;

    #[derive(Scalar, Debug, Clone, PartialEq)]
    #[graphql(name = "JSON", coercer = JsonCoercer)]
    struct Json(serde_json::Value);

    #[derive(SimpleObject, Debug, Clone)]
    struct Payload {
        label: String,
        meta: Json,
    }

    let server = Server::builder()
        .sdl(
            "scalar JSON\n\
             type Payload { label: String! meta: JSON! }\n\
             type Query {\n\
                 echo(v: JSON!): JSON!\n\
                 wrap(label: String!, meta: JSON!): Payload!\n\
             }",
        )
        .register(Json::register_scalar)
        .query("echo", |ctx| ctx.arg::<Json>("v"))
        .query("wrap", |ctx| {
            Ok(Payload {
                label: ctx.arg::<String>("label")?,
                meta: ctx.arg::<Json>("meta")?,
            })
        })
        .build()
        .expect("builds");

    assert_eq!(
        data(
            &server,
            Request::new(r#"{ echo(v: { k: [1, 2.5, "ok", true, null] }) }"#)
        ),
        r#"{"echo":{"k":[1,2.5,"ok",true,null]}}"#
    );

    let meta_vars = artemis_core::OrderedMap::from_iter([(
        "m".to_owned(),
        artemis_core::json::parse(r#"{"count":42,"tags":["a","b"]}"#).unwrap(),
    )]);
    assert_eq!(
        data(
            &server,
            Request::new(r#"query($m: JSON!) { wrap(label: "p1", meta: $m) { label meta } }"#)
                .variables(meta_vars)
        ),
        r#"{"wrap":{"label":"p1","meta":{"count":42,"tags":["a","b"]}}}"#
    );
}
