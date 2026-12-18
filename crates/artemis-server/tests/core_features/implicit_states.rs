//! Regression tests for the bugs the `ServerBuilder::build` model found
//! (`spec/asis/BuildAsIs.tla`), one per violated property; each failed
//! before the build's lifecycle was made explicit (`src/lifecycle.rs`,
//! `spec/Build.tla`). See `spec/README.md`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::{build_err, json, problems};
use artemis_core::incremental::IncrementalResult;
use artemis_core::{ExecutionResponse, FieldError, FieldResolver, ResolveContext, ResolveFuture};
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_federation::FederatedTracingOptions;
use artemis_server::{
    DiagnosticCode as C, DirectiveSite, FederationMode, MapResult, Request, Server, Value, stream,
};
use artemis_test::block_on;

/// Returns every key as an object with that `id`.
#[derive(Clone)]
struct Users;

impl BatchLoader for Users {
    type Key = String;
    type Value = Value;
    type Error = FieldError;
    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, FieldError>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|k| (k.clone(), Value::object([("id", Value::from(k.as_str()))])))
            .collect()))
    }
}

/// Another loader with the same key type.
#[derive(Clone)]
struct Accounts;

impl BatchLoader for Accounts {
    type Key = String;
    type Value = Value;
    type Error = FieldError;
    fn load_batch(
        &self,
        _: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, FieldError>> + Send {
        std::future::ready(Ok(HashMap::new()))
    }
}

/// `NoNoiseOnIncompleteSdl`: an SDL file that cannot be read leaves the
/// schema incomplete. Registrations used to be checked (and the schema
/// built) against the rest anyway, reporting `UNKNOWN_TYPE Book.title` and
/// `INVALID_SCHEMA Unknown type "Book"` for a type defined in the unread
/// file. Like a syntax error, a read error now suppresses that noise.
#[test]
fn an_unreadable_source_suppresses_registration_noise() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { book: Book }")
            .sdl_path("tests/fixtures/does-not-exist.graphql")
            .query("book", |_| Ok(Value::Null))
            .resolver("Book", "title", |_| Ok(Value::Null))
            .directive("upper", |_: &DirectiveSite<'_>, r| Ok(r)),
    );
    assert_eq!(
        problems(&err),
        [(
            C::SdlRead,
            Some("tests/fixtures/does-not-exist.graphql".to_owned())
        )]
    );
}

/// `FederationDisabledIsTrue` (incomplete SDL): in `Auto` mode a source
/// with a syntax error may be the one that links federation. Federation
/// used to be decided from the sources that parsed, so entity resolvers
/// were reported as `FEDERATION_DISABLED` next to the syntax error.
#[test]
fn a_broken_source_does_not_decide_federation() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Int }")
            .sdl(
                r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                   type User @key(fields: "id") { id: ID! "#,
            )
            .entity_from_representation("User"),
    );
    assert!(
        err.diagnostics.iter().all(|d| d.code == C::SdlSyntax),
        "{err}"
    );

    // Forcing federation off is schema-independent: still reported.
    let err = build_err(
        Server::builder()
            .sdl("type Query {")
            .federation(FederationMode::Off)
            .entity_from_representation("User"),
    );
    assert_eq!(
        problems(&err),
        [
            (C::SdlSyntax, Some("sdl #1".to_owned())),
            (C::FederationDisabled, None)
        ]
    );
}

/// `UnknownDirectiveIsTrue`: a wiring for a built-in directive used to be
/// reported as `UNKNOWN_DIRECTIVE` whenever the schema failed to build for
/// another reason (built-ins were only known from the built schema).
#[test]
fn builtin_directive_wirings_are_known_when_the_schema_does_not_build() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Missing @deprecated }")
            .query("a", |_| Ok(Value::Null))
            .directive("deprecated", |_: &DirectiveSite<'_>, r| Ok(r))
            .directive("nope", |_: &DirectiveSite<'_>, r| Ok(r)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::InvalidSchema, None),
            (C::UnknownDirective, Some("@nope".to_owned()))
        ]
    );
}

const RENAMED_LINK: &str = r#"
    extend schema
        @lk(url: "https://specs.apollo.dev/link/v1.0", as: "lk")
        @lk(url: "https://specs.apollo.dev/federation/v2.3",
            import: ["@shareable", { name: "@key", as: "@primaryKey" }])
    type Query { a: Int @shareable }
    type User @primaryKey(fields: "id") { id: ID! }
"#;

/// `ServesWhatTheSdlIs` / `FederationDisabledIsTrue`: `Auto` detected
/// federation only from an application *named* `link` (or `@key`), so a
/// federation v2 subgraph whose link spec is renamed (`as: "lk"`) built as
/// a plain schema — no `_service`, no `_entities` — or, with entity
/// resolvers, failed with a misleading `FEDERATION_DISABLED`.
#[test]
fn a_renamed_link_directive_is_detected_as_federation() {
    let server = Server::builder()
        .sdl(RENAMED_LINK)
        .query("a", |_| Ok(1))
        .entity_from_representation("User")
        .build()
        .expect("a federation v2 subgraph");
    assert!(server.is_federated());
    assert_eq!(
        json(
            &server,
            r#"{ _entities(representations: [{__typename: "User", id: "1"}]) { ... on User { id } } }"#
        ),
        r#"{"data":{"_entities":[{"id":"1"}]}}"#
    );

    // A federation link under a name that is not the link directive now
    // reaches the federation transform, which reports it.
    let err = build_err(
        Server::builder()
            .sdl(
                r#"extend schema @fed(url: "https://specs.apollo.dev/federation/v2.3")
                   type Query { a: Int }"#,
            )
            .query("a", |_| Ok(1)),
    );
    assert!(
        err.diagnostics.iter().all(|d| d.code == C::Federation),
        "{err}"
    );
}

const SUBGRAPH: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { a: Int }
    type User @key(fields: "id") { id: ID! }
"#;

/// `EntityLoaderVerified`: `entity_loader_named` was checked by loader
/// name only. A loader registered under that name with other types passed
/// startup, and every `_entities` call for the type then failed with
/// "Internal server error". It is now a `MISSING_LOADER` at startup.
#[test]
fn a_named_entity_loader_is_verified_with_its_types() {
    let err = build_err(
        Server::builder()
            .sdl(SUBGRAPH)
            .query("a", |_| Ok(1))
            .loader_factory_named("users", || DataLoader::new(Accounts))
            .entity_loader_named::<Users>("User", "users", "id"),
    );
    assert_eq!(
        problems(&err),
        [(C::MissingLoader, Some("User".to_owned()))]
    );
    let message = &err.diagnostics[0].message;
    assert!(
        message.contains("Users") && message.contains("Accounts"),
        "{message}"
    );

    let server = Server::builder()
        .sdl(SUBGRAPH)
        .query("a", |_| Ok(1))
        .loader_factory_named("users", || DataLoader::new(Users))
        .entity_loader_named::<Users>("User", "users", "id")
        .build()
        .expect("the named loader has the entity resolver's types");
    assert_eq!(
        json(
            &server,
            r#"{ _entities(representations: [{__typename: "User", id: "7"}]) { ... on User { id } } }"#
        ),
        r#"{"data":{"_entities":[{"id":"7"}]}}"#
    );

    let server_with_key = Server::builder()
        .sdl(SUBGRAPH)
        .query("a", |_| Ok(1))
        .loader_factory_named("users", || DataLoader::new(Users))
        .entity_loader_named_with_key::<Users>("User", "users", |rep| {
            rep.get("id").and_then(Value::as_str).map(str::to_owned)
        })
        .build()
        .expect("named entity loader with custom key closure builds");
    assert_eq!(
        json(
            &server_with_key,
            r#"{ _entities(representations: [{__typename: "User", id: "9"}]) { ... on User { id } } }"#
        ),
        r#"{"data":{"_entities":[{"id":"9"}]}}"#
    );
}

fn collect_server_incremental(server: &Server, query: &str) -> Vec<ExecutionResponse> {
    block_on(async {
        match server.execute_incremental(Request::new(query)).await {
            Err(resp) => vec![resp],
            Ok(mut s) => {
                let mut out = Vec::new();
                while let Some(p) = s.next().await {
                    out.push(p);
                }
                out
            }
        }
    })
}

/// `DirectiveWiringNotBypassed` (`ResolverRegistryAsIs.tla`): wrapping a
/// `FieldKind::ListStream` field with a `DirectiveWiring` (`apply_wirings`)
/// calls `registry.register_field(t, f, wrapped)`. Because `register_field`
/// previously left `list_streams` untouched, `@stream` queries bypassed both
/// security-guard directives and value-transforming directives completely.
#[test]
fn directive_wiring_on_list_stream_is_not_bypassed_under_stream() {
    struct DenyResolver;
    impl FieldResolver for DenyResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::ready_value(Err(FieldError::new("forbidden")))
        }
    }

    let secret_calls = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&secret_calls);

    let server = Server::builder()
        .sdl(
            r"
            directive @deny on FIELD_DEFINITION
            directive @tag on FIELD_DEFINITION
            type Query {
                secret: [String!] @deny
                tagged: [String!]! @tag
            }
            ",
        )
        .incremental_delivery(true)
        .query("secret", move |_| {
            sc.fetch_add(1, Ordering::SeqCst);
            Ok(stream::iter(["top_secret_1", "top_secret_2"]))
        })
        .query("tagged", |_| Ok(stream::iter(["a", "b"])))
        .directive("deny", |_: &DirectiveSite<'_>, _r| {
            Ok(Arc::new(DenyResolver) as Arc<dyn FieldResolver>)
        })
        .directive("tag", |_: &DirectiveSite<'_>, r| {
            Ok(Arc::new(MapResult::new(r, |res| match res {
                Ok(Value::List(items)) => Ok(Value::List(
                    items
                        .into_iter()
                        .map(|item| match item {
                            Value::String(s) => Value::String(format!("tagged:{s}")),
                            other => other,
                        })
                        .collect(),
                )),
                other => other,
            })) as Arc<dyn FieldResolver>)
        })
        .build()
        .expect("server with directive-wired list stream fields builds");

    // Non-streamed queries enforce @deny and apply @tag.
    let plain_deny = block_on(server.execute(Request::new("{ secret }")));
    assert_eq!(plain_deny.errors.len(), 1);
    assert_eq!(plain_deny.errors[0].message, "forbidden");
    assert_eq!(secret_calls.load(Ordering::SeqCst), 0);

    assert_eq!(
        json(&server, "{ tagged }"),
        r#"{"data":{"tagged":["tagged:a","tagged:b"]}}"#
    );

    // @stream must NOT bypass @deny!
    let stream_deny_payloads =
        collect_server_incremental(&server, "{ secret @stream(initialCount: 1) }");
    assert_eq!(
        stream_deny_payloads[0].errors.len(),
        1,
        "@stream must enforce @deny directive: {stream_deny_payloads:?}"
    );
    assert_eq!(stream_deny_payloads[0].errors[0].message, "forbidden");
    assert_eq!(
        secret_calls.load(Ordering::SeqCst),
        0,
        "underlying list stream must not run when @deny rejects"
    );

    // @stream must apply @tag transformation too.
    let stream_tag_payloads =
        collect_server_incremental(&server, "{ tagged @stream(initialCount: 1) }");
    let mut items = Vec::new();
    for p in &stream_tag_payloads {
        assert!(p.errors.is_empty(), "{:?}", p.errors);
        if let Some(Value::Object(obj)) = &p.data
            && let Some(Value::List(xs)) = obj.get("tagged")
        {
            items.extend(xs.iter().map(|x| x.as_str().unwrap().to_owned()));
        }
        if let Some(parts) = &p.incremental {
            for inc in &parts.incremental {
                if let IncrementalResult::Stream { items: xs, .. } = inc {
                    items.extend(xs.iter().map(|x| x.as_str().unwrap().to_owned()));
                }
            }
        }
    }
    assert_eq!(
        items,
        vec!["tagged:a".to_owned(), "tagged:b".to_owned()],
        "@stream must execute the @tag-wrapped resolver"
    );
}

/// `UnknownDirectiveIsTrue` with `incremental_delivery(true)`: when
/// `incremental_delivery(true)` is enabled and a plain schema fails to build
/// (`Stage::Rejected { federated: false }`), `@defer` and `@stream` are
/// built-in directives declared by `artemis-core` and must not be reported as
/// `UNKNOWN_DIRECTIVE`. When `incremental_delivery(false)`, they are unknown
/// unless declared in SDL.
#[test]
fn incremental_builtin_directive_wirings_are_known_when_schema_does_not_build() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { a: Missing }")
            .incremental_delivery(true)
            .query("a", |_| Ok(Value::Null))
            .directive("defer", |_: &DirectiveSite<'_>, r| Ok(r))
            .directive("stream", |_: &DirectiveSite<'_>, r| Ok(r))
            .directive("nope", |_: &DirectiveSite<'_>, r| Ok(r)),
    );
    assert_eq!(
        problems(&err),
        [
            (C::InvalidSchema, None),
            (C::UnknownDirective, Some("@nope".to_owned()))
        ]
    );

    // Without incremental_delivery(true), @defer and @stream are not built-in.
    let err_off = build_err(
        Server::builder()
            .sdl("type Query { a: Missing }")
            .query("a", |_| Ok(Value::Null))
            .directive("defer", |_: &DirectiveSite<'_>, r| Ok(r))
            .directive("stream", |_: &DirectiveSite<'_>, r| Ok(r)),
    );
    assert_eq!(
        problems(&err_off),
        [
            (C::InvalidSchema, None),
            (C::UnknownDirective, Some("@defer".to_owned())),
            (C::UnknownDirective, Some("@stream".to_owned())),
        ]
    );
}

/// Federated tracing is off by default and enabled with custom options via
/// `.federated_tracing(options)`.
#[test]
fn federated_tracing_custom_options_and_default_off() {
    let off = Server::builder()
        .sdl("type Query { a: Int }")
        .query("a", |_| Ok(1))
        .build()
        .expect("server builds");
    assert!(!off.has_federated_tracing());

    let server = Server::builder()
        .sdl("type Query { a: Int }")
        .query("a", |_| Ok(1))
        .federated_tracing(FederatedTracingOptions::new().should_trace(|_| true))
        .build()
        .expect("server builds");
    assert!(server.has_federated_tracing());

    // Without `FederatedTracingRequest::Ftv1` in request data, default options do
    // not emit `extensions.ftv1`; the custom `should_trace(|_| true)` predicate
    // must be active.
    let resp = block_on(server.execute(Request::new("{ a }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert!(
        resp.extensions.contains_key("ftv1"),
        "expected extensions.ftv1 from custom should_trace predicate, got {:?}",
        resp.extensions
    );
}
