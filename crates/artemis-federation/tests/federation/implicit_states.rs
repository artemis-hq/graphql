//! Regression tests for the implicit-state bugs found by model-checking
//! `artemis-federation` (see `spec/README.md`). Each test failed before its fix.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    BoxFuture, ExecutionRequest, FieldDef, FieldError, FieldWrapContext, FieldWrapper,
    Instrumentation, InstrumentationPhases, NextField, ObjectType, PathSegment, ResolveFuture,
    ResolvedValue, Value, execute,
};
use artemis_federation::{
    DiagnosticCode, EntityBatchResult, EntityContext, EntityResolver, FederationError,
    Representation, RepresentationEntityResolver, Subgraph, SubgraphBuilder, TransformedSubgraph,
};
use common::{reps, run};

fn build(sdl: &str) -> Result<Subgraph, FederationError> {
    SubgraphBuilder::new()
        .add_sdl(sdl)
        .entity_resolver_impl("P", RepresentationEntityResolver)
        .build()
}

fn assert_link_usage_error(sdl: &str, needle: &str) {
    match build(sdl) {
        Ok(s) => panic!(
            "accepted as federation {:?}; entities: {:?}",
            s.metadata().spec.version(),
            s.metadata().entities.keys().collect::<Vec<_>>()
        ),
        Err(err) => {
            assert!(
                err.has(DiagnosticCode::InvalidLinkDirectiveUsage),
                "unexpected errors: {err}"
            );
            assert!(err.to_string().contains(needle), "{err}");
        }
    }
}

// ---------------------------------------------------------------------------
// L-1 (spec/LinkResolution.tla, NoIgnoredSpecLink): a federation @link written
// with a directive name other than the link directive was skipped silently,
// and the subgraph was built as federation v1 (its renamed @key was ignored).
// ---------------------------------------------------------------------------

#[test]
fn federation_link_under_the_wrong_directive_name_is_an_error() {
    // The link spec is linked as @lk, then federation is linked with @link.
    assert_link_usage_error(
        r#"
        extend schema
          @lk(url: "https://specs.apollo.dev/link/v1.0", as: "lk")
          @link(url: "https://specs.apollo.dev/federation/v2.3", import: [{ name: "@key", as: "@primaryKey" }])
        type Query { a: Int }
        type P @primaryKey(fields: "id") { id: ID! }
        "#,
        "@link",
    );
}

#[test]
fn federation_link_without_the_link_directive_is_an_error() {
    // Shortest trace: one application, named @lk, with no link-spec bootstrap.
    assert_link_usage_error(
        r#"
        extend schema @lk(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { a: Int }
        type P @key(fields: "id") { id: ID! }
        "#,
        "@lk",
    );
}

// ---------------------------------------------------------------------------
// L-2 (spec/LinkResolution.tla, LinkNameMatchesNamespace): the link directive
// took the name of whichever application linked the link spec, ignoring its
// `as:`, so the link directive and the link spec's namespace disagreed.
// ---------------------------------------------------------------------------

#[test]
fn link_spec_application_must_use_its_own_as_name() {
    // `as: "lk"` renames the link directive to @lk, so the federation link
    // written as @lk was skipped and the schema was built as federation v1.
    assert_link_usage_error(
        r#"
        extend schema
          @link(url: "https://specs.apollo.dev/link/v1.0", as: "lk")
          @lk(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { a: Int }
        type P @key(fields: "id") { id: ID! }
        "#,
        "as: \"lk\"",
    );
    // Without `as:` the link directive is @link; generated
    // `directive @lk(..., for: link__Purpose)` mixed the two names.
    assert_link_usage_error(
        r#"
        extend schema
          @lk(url: "https://specs.apollo.dev/link/v1.0")
          @lk(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { a: Int }
        type P @key(fields: "id") { id: ID! }
        "#,
        "@lk",
    );
}

#[test]
fn consistently_renamed_link_directive_still_works() {
    let s = build(
        r#"
        extend schema
          @lk(url: "https://specs.apollo.dev/link/v1.0", as: "lk")
          @lk(url: "https://specs.apollo.dev/federation/v2.3", import: [{ name: "@key", as: "@primaryKey" }])
        type Query { a: Int }
        type P @primaryKey(fields: "id") { id: ID! }
        "#,
    )
    .expect("valid subgraph");
    assert!(s.metadata().spec.is_v2());
    assert_eq!(s.metadata().spec.link_directive_name(), "lk");
    assert!(s.metadata().entity("P").is_some());
}

// ---------------------------------------------------------------------------
// E-1 (spec/Entities.tla, ResultTypeMatches): a batch result was slotted back
// without checking that its __typename is a possible type of the
// representation's type, so a representation of one entity resolved as
// another.
// ---------------------------------------------------------------------------

const ENTITY_SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
type Query { a: Int }
type P @key(fields: "id") { id: ID! }
type U @key(fields: "id") { id: ID! name: String }
interface Node @key(fields: "id") { id: ID! }
type N1 implements Node @key(fields: "id") { id: ID! }
"#;

const Q: &str = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on U { name } } }";

fn returns_a_user() -> Value {
    Value::object([
        ("__typename", Value::from("U")),
        ("id", Value::from("1")),
        ("name", Value::from("not a P")),
    ])
}

fn entity_subgraph() -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .sync_entity_resolver("P", |_, _| Ok(returns_a_user()))
        .sync_entity_resolver("Node", |_, _| Ok(returns_a_user()))
        .entity_resolver_impl("U", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph")
}

fn assert_slot_failed(representation: &str, needle: &str) {
    let subgraph = entity_subgraph();
    let response = run(subgraph.schema(), Q, Some(&reps(representation)));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[null]}"#,
        "errors: {:?}",
        response.errors
    );
    assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
    assert!(
        response.errors[0].message.contains(needle),
        "{}",
        response.errors[0].message
    );
    assert_eq!(
        response.errors[0].path,
        vec![
            PathSegment::Field("_entities".to_owned()),
            PathSegment::Index(0)
        ]
    );
}

#[test]
fn object_entity_cannot_resolve_to_another_entity_type() {
    assert_slot_failed(r#"[{ __typename: "P", id: "1" }]"#, "\"U\"");
}

#[test]
fn interface_entity_resolves_only_to_its_implementations() {
    assert_slot_failed(r#"[{ __typename: "Node", id: "1" }]"#, "\"U\"");
}

// ---------------------------------------------------------------------------
// D-1 (spec/Entities.tla, NoDispatchPanic): a custom EntityResolver
// returning `is_sync_per_item() == true` while `resolve_entity_sync` returns
// `Err(rep)` panicked at `.expect("is_sync_per_item resolver must return Ok")`
// instead of falling back to `resolve_entities_sync` / `resolve_entities`.
// ---------------------------------------------------------------------------

struct ClaimedSyncButFallsBack {
    async_calls: AtomicUsize,
}

impl EntityResolver for ClaimedSyncButFallsBack {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    // Intentionally leaves `resolve_entity_sync` at its default `Err(rep)`
    // and `resolve_entities_sync` at its default `Err(reps)`.

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        self.async_calls.fetch_add(1, Ordering::Relaxed);
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

struct PartialSyncFallback {
    sync_hits: AtomicUsize,
    async_items: AtomicUsize,
}

impl EntityResolver for PartialSyncFallback {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    fn resolve_entity_sync(
        &self,
        _ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        // Resolve id "1" synchronously; hand other ids back to the batch path.
        if representation.get("id").and_then(Value::as_str) == Some("1") {
            self.sync_hits.fetch_add(1, Ordering::Relaxed);
            Ok(Ok(ResolvedValue::new(representation.into_value())))
        } else {
            Err(representation)
        }
    }

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        self.async_items
            .fetch_add(representations.len(), Ordering::Relaxed);
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

#[test]
fn is_sync_per_item_with_err_resolve_entity_sync_falls_back_without_panicking() {
    let p_resolver = Arc::new(ClaimedSyncButFallsBack {
        async_calls: AtomicUsize::new(0),
    });
    let u_resolver = Arc::new(ClaimedSyncButFallsBack {
        async_calls: AtomicUsize::new(0),
    });
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", Arc::clone(&p_resolver))
        .entity_resolver_impl("U", Arc::clone(&u_resolver))
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");

    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";

    // Single-type contiguous batch (`resolve_one_batch`, Contiguous(n)).
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "P", id: "1" }, { __typename: "P", id: "2" }]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},{"__typename":"P","id":"2"}]}"#
    );

    // Single-type with trailing routing failure (`resolve_one_batch`, Contiguous(len < n)).
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "P", id: "1" }, { __typename: "Unknown", id: "2" }]"#,
        )),
    );
    assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},null]}"#
    );

    // Single-type sparse batch (`resolve_one_batch`, Sparse).
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "Unknown", id: "0" }, { __typename: "P", id: "1" }]"#,
        )),
    );
    assert_eq!(resp.errors.len(), 1, "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[null,{"__typename":"P","id":"1"}]}"#
    );

    // Multi-type where all resolvers claim `is_sync_per_item = true` (`resolve_many_batches`).
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "P", id: "1" }, { __typename: "U", id: "2" }]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},{"__typename":"U","id":"2"}]}"#
    );
    assert_eq!(p_resolver.async_calls.load(Ordering::Relaxed), 4);
    assert_eq!(u_resolver.async_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn partial_sync_per_item_fallback_resolves_each_item_once() {
    let p_resolver = Arc::new(PartialSyncFallback {
        sync_hits: AtomicUsize::new(0),
        async_items: AtomicUsize::new(0),
    });
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", Arc::clone(&p_resolver))
        .entity_resolver_impl("U", RepresentationEntityResolver)
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");

    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } } }";
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "P", id: "1" }, { __typename: "P", id: "2" }, { __typename: "P", id: "3" }]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},{"__typename":"P","id":"2"},{"__typename":"P","id":"3"}]}"#
    );
    assert_eq!(p_resolver.sync_hits.load(Ordering::Relaxed), 1);
    assert_eq!(p_resolver.async_items.load(Ordering::Relaxed), 2);
}

// ---------------------------------------------------------------------------
// D-2 (spec/Entities.tla, SyncPerItemConsistent): a resolver with
// `is_sync_per_item() == true` and `resolve_entity_sync -> Ok` (leaving
// `resolve_entities_sync` default) was silently bypassed in mixed sync+async
// `resolve_many_batches` and routed through async `resolve_entities`.
// ---------------------------------------------------------------------------

struct SyncPerItemOnly {
    sync_item_calls: AtomicUsize,
    async_batch_calls: AtomicUsize,
}

impl EntityResolver for SyncPerItemOnly {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    fn resolve_entity_sync(
        &self,
        _ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        self.sync_item_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Ok(ResolvedValue::new(representation.into_value())))
    }

    // Intentionally leaves `resolve_entities_sync` at its default `Err`.

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        self.async_batch_calls.fetch_add(1, Ordering::Relaxed);
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

struct AsyncOnly;

impl EntityResolver for AsyncOnly {
    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

#[test]
fn sync_per_item_resolver_is_not_bypassed_in_mixed_batches() {
    let p_resolver = Arc::new(SyncPerItemOnly {
        sync_item_calls: AtomicUsize::new(0),
        async_batch_calls: AtomicUsize::new(0),
    });
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", Arc::clone(&p_resolver))
        .entity_resolver_impl("U", AsyncOnly)
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");

    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[{ __typename: "P", id: "1" }, { __typename: "U", id: "2" }, { __typename: "P", id: "3" }]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},{"__typename":"U","id":"2"},{"__typename":"P","id":"3"}]}"#
    );
    assert_eq!(
        p_resolver.sync_item_calls.load(Ordering::Relaxed),
        2,
        "mixed batch must still dispatch `is_sync_per_item` resolver via `resolve_entity_sync`"
    );
    assert_eq!(
        p_resolver.async_batch_calls.load(Ordering::Relaxed),
        0,
        "mixed batch must not fall back to async `resolve_entities` when `resolve_entity_sync` succeeds"
    );
}

struct SyncPerItemFallsBackToSyncBatch {
    sync_batch_calls: AtomicUsize,
    async_batch_calls: AtomicUsize,
}

impl EntityResolver for SyncPerItemFallsBackToSyncBatch {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    fn resolve_entities_sync(
        &self,
        _ctx: EntityContext<'_>,
        representations: Vec<Representation>,
    ) -> Result<EntityBatchResult, Vec<Representation>> {
        self.sync_batch_calls.fetch_add(1, Ordering::Relaxed);
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Ok(Ok(out))
    }

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        self.async_batch_calls.fetch_add(1, Ordering::Relaxed);
        let out = representations
            .into_iter()
            .map(|r| Ok(ResolvedValue::new(r.into_value())))
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

#[test]
fn mixed_and_all_sync_partial_fallbacks_preserve_order_and_never_double_resolve() {
    let p_partial = Arc::new(PartialSyncFallback {
        sync_hits: AtomicUsize::new(0),
        async_items: AtomicUsize::new(0),
    });
    let u_sync_batch = Arc::new(SyncPerItemFallsBackToSyncBatch {
        sync_batch_calls: AtomicUsize::new(0),
        async_batch_calls: AtomicUsize::new(0),
    });
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", Arc::clone(&p_partial))
        .entity_resolver_impl("U", Arc::clone(&u_sync_batch))
        .entity_resolver_impl("Node", AsyncOnly)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");

    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } ... on N1 { id } } }";

    // All-`is_sync_per_item` multi-type request where P partially falls back to async
    // and U falls back to `resolve_entities_sync`.
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[
              { __typename: "P", id: "1" },
              { __typename: "U", id: "10" },
              { __typename: "P", id: "2" },
              { __typename: "U", id: "11" }
            ]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"P","id":"1"},{"__typename":"U","id":"10"},{"__typename":"P","id":"2"},{"__typename":"U","id":"11"}]}"#
    );
    assert_eq!(p_partial.sync_hits.load(Ordering::Relaxed), 1);
    assert_eq!(p_partial.async_items.load(Ordering::Relaxed), 1);
    assert_eq!(u_sync_batch.sync_batch_calls.load(Ordering::Relaxed), 1);
    assert_eq!(u_sync_batch.async_batch_calls.load(Ordering::Relaxed), 0);

    // Mixed sync+async request where P partially falls back alongside an async Node batch.
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[
              { __typename: "N1", id: "0" },
              { __typename: "P", id: "1" },
              { __typename: "U", id: "20" },
              { __typename: "P", id: "3" }
            ]"#,
        )),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"N1","id":"0"},{"__typename":"P","id":"1"},{"__typename":"U","id":"20"},{"__typename":"P","id":"3"}]}"#
    );
    assert_eq!(p_partial.sync_hits.load(Ordering::Relaxed), 2);
    assert_eq!(p_partial.async_items.load(Ordering::Relaxed), 2);
    assert_eq!(u_sync_batch.sync_batch_calls.load(Ordering::Relaxed), 2);
    assert_eq!(u_sync_batch.async_batch_calls.load(Ordering::Relaxed), 0);
}

// ---------------------------------------------------------------------------
// TR-1 (transform.rs:271-296): `@interfaceObject` on a type definition was
// dropped when `@key` appeared on a subsequent `extend type` definition.
// ---------------------------------------------------------------------------

#[test]
fn interface_object_collected_regardless_of_key_extension_order() {
    let sdl = r#"
        extend schema @link(
            url: "https://specs.apollo.dev/federation/v2.3",
            import: ["@key", "@interfaceObject"]
        )
        type Query { ok: Boolean }
        type Media @interfaceObject { id: ID! }
        extend type Media @key(fields: "id") { title: String }
    "#;
    let subgraph = SubgraphBuilder::new()
        .add_sdl(sdl)
        .entity_resolver_impl("Media", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let media = subgraph.metadata().entity("Media").expect("Media entity");
    assert!(
        media.interface_object,
        "@interfaceObject on `type Media` must not be lost when `@key` is on a later `extend type Media`"
    );

    let sdl_same_type_after = r#"
        extend schema @link(
            url: "https://specs.apollo.dev/federation/v2.3",
            import: ["@key", "@interfaceObject"]
        )
        type Query { ok: Boolean }
        type Media @key(fields: "id") @interfaceObject { id: ID! }
    "#;
    let subgraph2 = SubgraphBuilder::new()
        .add_sdl(sdl_same_type_after)
        .entity_resolver_impl("Media", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let media2 = subgraph2.metadata().entity("Media").expect("Media entity");
    assert!(
        media2.interface_object,
        "@interfaceObject after `@key` on the same type must be recorded"
    );
}

#[test]
fn mixed_sync_and_async_batches_preserve_batch_error_order() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .async_entity_batch_resolver("P", |_ctx, reps| async move {
            Ok(reps
                .into_iter()
                .map(|r| {
                    Err(FieldError::new(format!(
                        "P failed: {}",
                        r.get("id").unwrap()
                    )))
                })
                .collect())
        })
        .sync_entity_resolver("U", |_ctx, r| {
            Err(FieldError::new(format!(
                "U failed: {}",
                r.get("id").unwrap()
            )))
        })
        .async_entity_batch_resolver("N1", |_ctx, reps| async move {
            Ok(reps
                .into_iter()
                .map(|r| {
                    Err(FieldError::new(format!(
                        "N1 failed: {}",
                        r.get("id").unwrap()
                    )))
                })
                .collect())
        })
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");

    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } ... on N1 { id } } }";
    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[
              { __typename: "P", id: "0" },
              { __typename: "U", id: "1" },
              { __typename: "N1", id: "2" },
              { __typename: "U", id: "3" }
            ]"#,
        )),
    );
    let msgs: Vec<&str> = resp.errors.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(
        msgs,
        vec![
            "P failed: \"0\"",
            "U failed: \"1\"",
            "U failed: \"3\"",
            "N1 failed: \"2\"",
        ]
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null,null,null]}"#
    );

    // Contiguous sync batch first, then async batch.
    let resp2 = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[
              { __typename: "U", id: "0" },
              { __typename: "U", id: "1" },
              { __typename: "P", id: "2" }
            ]"#,
        )),
    );
    let msgs2: Vec<&str> = resp2.errors.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(
        msgs2,
        vec!["U failed: \"0\"", "U failed: \"1\"", "P failed: \"2\""]
    );
}

// ---------------------------------------------------------------------------
// E-2 / E-3 (spec/Entities.tla, NoLeakedErrorsOnCancel):
// Dropping `_entities`'s pending `ResolveFuture` mid-`.await` (e.g., timeout
// or `tokio::select!` cancellation via a `FieldWrapper`) must not leave torn
// partial errors already emitted into `ResolveContext`.
// ---------------------------------------------------------------------------

/// `FieldWrapper` that polls `_entities`'s pending `ResolveFuture` once so
/// it is genuinely suspended mid-`.await`, then drops it and returns an empty
/// list so any leaked errors in `ResolveContext` show up in `response.errors`.
struct DropEntitiesMidAwait {
    cancelled_count: AtomicUsize,
}

impl FieldWrapper for DropEntitiesMidAwait {
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        field_def.name == "_entities"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let fut = next.resolve(ctx);
        match fut.into_step() {
            artemis_core::ResolveStep::Pending(mut inner) => {
                // Poll once to ensure the async future is genuinely mid-`.await`.
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let poll = inner.as_mut().poll(&mut cx);
                assert!(
                    poll.is_pending(),
                    "expected _entities future to suspend mid-await"
                );
                // Drop the suspended future mid-`.await`.
                drop(inner);
                self.cancelled_count.fetch_add(1, Ordering::Relaxed);
                ResolveFuture::ok(Value::List(Vec::new()))
            }
            artemis_core::ResolveStep::Ready(_) => {
                panic!("expected ResolveStep::Pending for async fallback test")
            }
        }
    }
}

impl Instrumentation for DropEntitiesMidAwait {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

/// Sync-per-item resolver whose behavior is driven by `id`:
/// - `"err"` -> synchronous `Ok(Err(FieldError))`
/// - `"bad_type"` -> synchronous `Ok(Ok({ __typename: "U", ... }))` (invalid typename for `P`)
/// - `"async_pending"` -> falls back (`Err(rep)`) to a never-completing async future
/// - `"async_err"` -> falls back (`Err(rep)`) to an async batch returning item error
/// - anything else -> synchronous `Ok(Ok(rep))`
struct PartialSyncWithErrors {
    label: &'static str,
}

impl EntityResolver for PartialSyncWithErrors {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    fn resolve_entity_sync(
        &self,
        _ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<ResolvedValue, FieldError>, Representation> {
        match representation.get("id").and_then(Value::as_str) {
            Some("err") => Ok(Err(FieldError::new(format!("{} sync err", self.label)))),
            Some("bad_type") => Ok(Ok(ResolvedValue::new(returns_a_user()))),
            Some("async_pending" | "async_err") => Err(representation),
            _ => Ok(Ok(ResolvedValue::new(representation.into_value()))),
        }
    }

    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        let label = self.label;
        if representations
            .iter()
            .any(|r| r.get("id").and_then(Value::as_str) == Some("async_pending"))
        {
            return Box::pin(std::future::pending());
        }
        Box::pin(async move {
            let out = representations
                .into_iter()
                .map(|r| match r.get("id").and_then(Value::as_str) {
                    Some("async_err") => Err(FieldError::new(format!("{label} async err"))),
                    _ => Ok(ResolvedValue::new(r.into_value())),
                })
                .collect();
            Ok(out)
        })
    }
}

struct PendingAsyncOnly;

impl EntityResolver for PendingAsyncOnly {
    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        _representations: Vec<Representation>,
    ) -> BoxFuture<'a, EntityBatchResult> {
        Box::pin(std::future::pending())
    }
}

fn run_cancelled(
    subgraph: &Subgraph,
    query: &str,
    representations: &str,
) -> (artemis_core::ExecutionResponse, usize) {
    let wrapper = Arc::new(DropEntitiesMidAwait {
        cancelled_count: AtomicUsize::new(0),
    });
    let Value::Object(vars) = common::v(&reps(representations)) else {
        panic!("variables must be an object");
    };
    let req = ExecutionRequest::new(query)
        .variables(vars)
        .instrumentation(Arc::clone(&wrapper) as Arc<dyn Instrumentation>);
    let resp = artemis_test::block_on(execute(subgraph.schema(), req));
    (resp, wrapper.cancelled_count.load(Ordering::Relaxed))
}

#[test]
fn dropping_single_batch_partial_sync_fallback_mid_await_leaks_no_errors() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", PartialSyncWithErrors { label: "P" })
        .entity_resolver_impl("U", PartialSyncWithErrors { label: "U" })
        .entity_resolver_impl("Node", PendingAsyncOnly)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";

    // 1. Full contiguous batch (`resolve_one_sync_per_item`): sync item error on slot 0,
    //    async fallback on slot 1.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[{ __typename: "P", id: "err" }, { __typename: "P", id: "async_pending" }]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_one_sync_per_item leaked errors on mid-await drop: {:?}",
        resp.errors
    );

    // 2. Full contiguous batch (`resolve_one_sync_per_item`): invalid __typename on slot 0,
    //    async fallback on slot 1.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[{ __typename: "P", id: "bad_type" }, { __typename: "P", id: "async_pending" }]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_one_sync_per_item leaked invalid-typename error on mid-await drop: {:?}",
        resp.errors
    );

    // 3. Partial contiguous batch (`resolve_one_sync_per_item`, Contiguous(len < n)):
    //    sync item error on slot 0, async fallback on slot 1, routing error on slot 2.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "P", id: "err" },
            { __typename: "P", id: "async_pending" },
            { __typename: "Unknown", id: "2" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_one_sync_per_item (Contiguous len < n) leaked errors on mid-await drop: {:?}",
        resp.errors
    );

    // 4. Sparse single batch (`resolve_one_sync_per_item`, Sparse):
    //    routing error on slot 0, sync item error on slot 1, async fallback on slot 2.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "Unknown", id: "0" },
            { __typename: "P", id: "err" },
            { __typename: "P", id: "async_pending" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_one_sync_per_item (Sparse) leaked errors on mid-await drop: {:?}",
        resp.errors
    );

    // 5. Routing error alongside a pure async batch.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "Unknown", id: "0" },
            { __typename: "Node", id: "1" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "routing error leaked on mid-await drop: {:?}",
        resp.errors
    );
}

#[test]
fn dropping_many_all_sync_partial_fallback_mid_await_leaks_no_errors() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", PartialSyncWithErrors { label: "P" })
        .entity_resolver_impl("U", PartialSyncWithErrors { label: "U" })
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";

    // Case A: batch 0 (`P`) fails sync on slot 0 and falls back async on slot 1;
    // batch 1 (`U`) fails sync post-fallback.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "P", id: "err" },
            { __typename: "P", id: "async_pending" },
            { __typename: "U", id: "err" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_many_all_sync_per_item leaked pre-fallback error on mid-await drop: {:?}",
        resp.errors
    );

    // Case B: batch 0 (`U`) completes sync with an error before batch 1 (`P`)
    // falls back to async.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "U", id: "err" },
            { __typename: "P", id: "async_pending" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_many_all_sync_per_item leaked earlier sync batch error on mid-await drop: {:?}",
        resp.errors
    );

    // Case C: sparse batches where batch 0 (`U`) has an error before batch 1 (`P`)
    // has a partial fallback.
    let (resp, cancelled) = run_cancelled(
        &subgraph,
        query,
        r#"[
            { __typename: "U", id: "err" },
            { __typename: "P", id: "err" },
            { __typename: "U", id: "ok" },
            { __typename: "P", id: "async_pending" }
        ]"#,
    );
    assert_eq!(cancelled, 1);
    assert!(
        resp.errors.is_empty(),
        "resolve_many_all_sync_per_item (sparse) leaked errors on mid-await drop: {:?}",
        resp.errors
    );
}

#[test]
fn dropping_mixed_sync_and_async_batches_mid_await_leaks_no_errors() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", PartialSyncWithErrors { label: "P" })
        .entity_resolver_impl("U", PendingAsyncOnly)
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";

    // `resolve_many_mixed_batches`: `P` completes sync with an error while the
    // async-only `U` batch is in flight. First with `P` contiguous and a
    // trailing routing error, then with `P` sparse and a leading one.
    for representations in [
        r#"[
            { __typename: "P", id: "err" },
            { __typename: "U", id: "1" },
            { __typename: "Unknown", id: "2" }
        ]"#,
        r#"[
            { __typename: "Unknown", id: "0" },
            { __typename: "U", id: "1" },
            { __typename: "P", id: "err" }
        ]"#,
    ] {
        let (resp, cancelled) = run_cancelled(&subgraph, query, representations);
        assert_eq!(cancelled, 1);
        assert!(
            resp.errors.is_empty(),
            "resolve_many_mixed_batches leaked errors on mid-await drop: {:?}",
            resp.errors
        );
    }
}

#[test]
fn single_batch_fallback_completed_reports_routing_then_sync_then_async_errors() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", PartialSyncWithErrors { label: "P" })
        .entity_resolver_impl("U", RepresentationEntityResolver)
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } } }";

    // Contiguous (`P` first) and sparse (`P` last) single-batch layouts.
    for (representations, [routing, sync, fallback]) in [
        (
            r#"[
                { __typename: "P", id: "err" },
                { __typename: "P", id: "async_err" },
                { __typename: "Unknown", id: "2" }
            ]"#,
            [2, 0, 1],
        ),
        (
            r#"[
                { __typename: "Unknown", id: "0" },
                { __typename: "P", id: "err" },
                { __typename: "P", id: "async_err" }
            ]"#,
            [0, 1, 2],
        ),
    ] {
        let resp = run(subgraph.schema(), query, Some(&reps(representations)));
        let summary: Vec<(&str, usize)> = resp
            .errors
            .iter()
            .map(|e| {
                let PathSegment::Index(i) = e.path[1] else {
                    panic!("expected index path");
                };
                (e.message.as_str(), i)
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                (
                    "Type \"Unknown\" is not an entity type in this subgraph",
                    routing
                ),
                ("P sync err", sync),
                ("P async err", fallback),
            ]
        );
    }
}

#[test]
fn partial_sync_fallback_completed_preserves_deterministic_error_order() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(ENTITY_SDL)
        .entity_resolver_impl("P", PartialSyncWithErrors { label: "P" })
        .entity_resolver_impl("U", PartialSyncWithErrors { label: "U" })
        .entity_resolver_impl("Node", RepresentationEntityResolver)
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .expect("valid subgraph");
    let query = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on P { id } ... on U { id } } }";

    let resp = run(
        subgraph.schema(),
        query,
        Some(&reps(
            r#"[
                { __typename: "Unknown", id: "0" },
                { __typename: "P", id: "err" },
                { __typename: "U", id: "err" },
                { __typename: "P", id: "async_err" }
            ]"#,
        )),
    );
    let summary: Vec<(&str, usize)> = resp
        .errors
        .iter()
        .map(|e| {
            let PathSegment::Index(i) = e.path[1] else {
                panic!("expected index path");
            };
            (e.message.as_str(), i)
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            ("Type \"Unknown\" is not an entity type in this subgraph", 0),
            ("P sync err", 1),
            ("P async err", 3),
            ("U sync err", 2),
        ]
    );
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null,null,null]}"#
    );
}

// ---------------------------------------------------------------------------
// SB-1 / SB-2 (spec/SubgraphBuilder.tla, DuplicateTransformedFails &
// DuplicateTransformedReported): calling `add_transformed` more than once
// silently overwrote and dropped the first `TransformedSubgraph` instead of
// failing with `DiagnosticCode::ConflictingSchemaSource`, and combining
// duplicate `add_transformed` with `add_sdl` / `add_ast` omitted the
// duplicate-transformed diagnostic.
// ---------------------------------------------------------------------------

const SUBGRAPH_SOURCE_SDL_A: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
type Query { a: String }
type A @key(fields: "id") { id: ID! }
"#;

const SUBGRAPH_SOURCE_SDL_B: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
type Query { b: Int }
type B @key(fields: "id") { id: ID! }
"#;

#[test]
fn duplicate_add_transformed_fails_instead_of_silently_dropping_first() {
    let t1 = TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).expect("t1 transforms");
    let t2 = TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).expect("t2 transforms");

    let err = SubgraphBuilder::new()
        .add_transformed(t1)
        .add_transformed(t2)
        .build()
        .expect_err("duplicate add_transformed must fail rather than drop t1");
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(
        err.diagnostics[0].code,
        DiagnosticCode::ConflictingSchemaSource
    );
    assert!(
        err.diagnostics[0].message.contains("add_transformed"),
        "{}",
        err.diagnostics[0].message
    );

    // Calling add_transformed three times still reports a single duplicate conflict.
    let err3 = SubgraphBuilder::new()
        .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
        .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
        .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
        .build()
        .expect_err("triple add_transformed must fail");
    assert_eq!(err3.diagnostics.len(), 1, "{err3}");
    assert_eq!(
        err3.diagnostics[0].code,
        DiagnosticCode::ConflictingSchemaSource
    );
}

#[test]
fn duplicate_add_transformed_combined_with_sdl_or_ast_reports_both_conflicts_and_parse_errors() {
    let extra_ast = artemis_parser::parse_type_system("type Extra { id: ID }")
        .into_result()
        .expect("parses");

    // 1. Valid SDL + two transformed subgraphs (every ordering).
    for err in [
        SubgraphBuilder::new()
            .add_sdl("type Extra { id: ID }")
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
            .build()
            .expect_err("sdl + t1 + t2 must fail"),
        SubgraphBuilder::new()
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
            .add_sdl("type Extra { id: ID }")
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
            .build()
            .expect_err("t1 + sdl + t2 must fail"),
        SubgraphBuilder::new()
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
            .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
            .add_ast(extra_ast)
            .build()
            .expect_err("t1 + t2 + ast must fail"),
    ] {
        let conflicts: Vec<_> = err
            .diagnostics
            .iter()
            .filter(|d| d.code == DiagnosticCode::ConflictingSchemaSource)
            .collect();
        assert_eq!(
            conflicts.len(),
            2,
            "expected both duplicate and mixed ConflictingSchemaSource diagnostics, got: {err}"
        );
        assert!(
            conflicts
                .iter()
                .any(|d| d.message.contains("only be called once")),
            "missing duplicate diagnostic: {err}"
        );
        assert!(
            conflicts
                .iter()
                .any(|d| d.message.contains("cannot combine")),
            "missing mixed diagnostic: {err}"
        );
        assert!(!err.has(DiagnosticCode::InvalidGraphQL), "{err}");
    }

    // 2. Invalid SDL + two transformed subgraphs preserves parse errors alongside both conflicts.
    for (err, want_parse_errs) in [
        (
            SubgraphBuilder::new()
                .add_sdl("type Broken {")
                .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
                .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
                .build()
                .expect_err("bad_sdl + t1 + t2 must fail"),
            1,
        ),
        (
            SubgraphBuilder::new()
                .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
                .add_sdl("type Broken {")
                .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_B).unwrap())
                .add_sdl("type AlsoBroken {")
                .build()
                .expect_err("t1 + bad_sdl + t2 + bad_sdl2 must fail"),
            2,
        ),
    ] {
        let conflicts = err
            .diagnostics
            .iter()
            .filter(|d| d.code == DiagnosticCode::ConflictingSchemaSource)
            .count();
        let parse_errs = err
            .diagnostics
            .iter()
            .filter(|d| d.code == DiagnosticCode::InvalidGraphQL)
            .count();
        assert_eq!(conflicts, 2, "expected 2 conflict diagnostics: {err}");
        assert_eq!(
            parse_errs, want_parse_errs,
            "expected every parse error preserved: {err}"
        );
    }
}

// Not a regression: this held before `SchemaSource` too (AllParseErrorsPreserved).
#[test]
fn mixed_transformed_and_invalid_sdl_preserves_all_parse_errors_regardless_of_order() {
    let err_before = SubgraphBuilder::new()
        .add_sdl("type Broken1 {")
        .add_transformed(TransformedSubgraph::from_sdl(SUBGRAPH_SOURCE_SDL_A).unwrap())
        .add_sdl("type Broken2 {")
        .build()
        .expect_err("mixed with invalid SDL must fail");
    let conflicts = err_before
        .diagnostics
        .iter()
        .filter(|d| d.code == DiagnosticCode::ConflictingSchemaSource)
        .count();
    let parse_errs = err_before
        .diagnostics
        .iter()
        .filter(|d| d.code == DiagnosticCode::InvalidGraphQL)
        .count();
    assert_eq!(conflicts, 1, "{err_before}");
    assert_eq!(parse_errs, 2, "{err_before}");

    // Pure SDL with parse errors mixed with valid SDL reports all parse errors and no conflict.
    let err_parse_only = SubgraphBuilder::new()
        .add_sdl("type Broken1 {")
        .add_sdl(SUBGRAPH_SOURCE_SDL_A)
        .add_sdl("type Broken2 {")
        .build()
        .expect_err("invalid SDL must fail");
    assert!(!err_parse_only.has(DiagnosticCode::ConflictingSchemaSource));
    assert_eq!(
        err_parse_only
            .diagnostics
            .iter()
            .filter(|d| d.code == DiagnosticCode::InvalidGraphQL)
            .count(),
        2,
        "{err_parse_only}"
    );
}

// ---------------------------------------------------------------------------
// TR-2 / TR-3 / TR-4 (spec/TransformRoots.tla): `transform_documents`
// previously resolved `query_type` with last-write-wins across both
// `schema { ... }` and `extend schema { ... }`, disagreeing with
// `artemis-core` when `extend schema` followed `schema`, when duplicate
// `query:` roots appeared, or when a repeated `schema { ... }` block
// followed the first.
// ---------------------------------------------------------------------------

#[test]
fn transform_root_schema_wins_over_extend_schema_in_every_order() {
    let schema_doc = r#"
        schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) {
            query: SchemaQuery
        }
        type SchemaQuery { a: Int }
        type ExtQuery { b: Int }
    "#;
    let ext_doc = "
        extend schema {
            query: ExtQuery
        }
    ";

    let forward = TransformedSubgraph::from_documents(vec![
        artemis_federation::transform::parse_sdl(schema_doc).unwrap(),
        artemis_federation::transform::parse_sdl(ext_doc).unwrap(),
    ])
    .expect("transform succeeds; schema-level duplicate diagnostics belong to artemis-core");

    let reverse = TransformedSubgraph::from_documents(vec![
        artemis_federation::transform::parse_sdl(ext_doc).unwrap(),
        artemis_federation::transform::parse_sdl(schema_doc).unwrap(),
    ])
    .expect("transform succeeds regardless of document order");

    assert_eq!(forward.metadata.query_type, "SchemaQuery");
    assert_eq!(reverse.metadata.query_type, "SchemaQuery");

    // Synthetic `_service` extension attaches to `SchemaQuery` in both orders, never `ExtQuery`.
    for transformed in [&forward, &reverse] {
        let printed = artemis_parser::print_document(&transformed.document);
        assert!(
            printed.contains("extend type SchemaQuery {\n  _service: _Service!\n}"),
            "expected synthetic _service on SchemaQuery, got:\n{printed}"
        );
        assert!(
            !printed.contains("extend type ExtQuery"),
            "must not attach synthetic _service to losing ExtQuery:\n{printed}"
        );
    }

    // Building the full subgraph still reports artemis-core's duplicate query root diagnostic.
    let err = SubgraphBuilder::new()
        .add_sdl(schema_doc)
        .add_sdl(ext_doc)
        .build()
        .expect_err("artemis-core rejects duplicate query root");
    assert!(err.has(DiagnosticCode::InvalidSchema), "{err}");
    assert!(
        err.to_string()
            .contains("Must provide only one query type in schema."),
        "{err}"
    );
}

#[test]
fn transform_root_reserved_field_check_targets_winning_schema_query() {
    // `_service` on the winning `schema` query type must be caught even when an
    // `extend schema { query: ExtQuery }` follows it.
    let err = TransformedSubgraph::from_sdl(
        r#"
        schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) {
            query: SchemaQuery
        }
        extend schema {
            query: ExtQuery
        }
        type SchemaQuery { _service: String }
        type ExtQuery { ok: Int }
        "#,
    )
    .expect_err("reserved _service on winning SchemaQuery must fail");
    assert!(err.has(DiagnosticCode::ReservedName), "{err}");
    assert!(err.to_string().contains("SchemaQuery._service"), "{err}");

    // Conversely, `_service` on the losing `ExtQuery` is not treated as the
    // query root's reserved field during transform.
    let ok = TransformedSubgraph::from_sdl(
        r#"
        schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"]) {
            query: SchemaQuery
        }
        extend schema {
            query: ExtQuery
        }
        type SchemaQuery { ok: Int }
        type ExtQuery { _service: String }
        "#,
    )
    .expect("transform checks reserved fields on winning SchemaQuery only");
    assert_eq!(ok.metadata.query_type, "SchemaQuery");
}

#[test]
fn transform_root_first_wins_within_schema_and_extend_schema() {
    // Duplicate `query:` inside a single `schema` block: first wins.
    let dup_in_schema = TransformedSubgraph::from_sdl(
        "
        schema {
            query: FirstSchemaQ
            query: SecondSchemaQ
        }
        type FirstSchemaQ { a: Int }
        type SecondSchemaQ { b: Int }
        ",
    )
    .expect("transform succeeds");
    assert_eq!(dup_in_schema.metadata.query_type, "FirstSchemaQ");

    // Duplicate `query:` across multiple `extend schema` blocks: first wins.
    let dup_ext_blocks = TransformedSubgraph::from_documents(vec![
        artemis_federation::transform::parse_sdl("extend schema { query: FirstExtQ }").unwrap(),
        artemis_federation::transform::parse_sdl("extend schema { query: SecondExtQ }").unwrap(),
        artemis_federation::transform::parse_sdl(
            "type FirstExtQ { a: Int } type SecondExtQ { b: Int }",
        )
        .unwrap(),
    ])
    .expect("transform succeeds");
    assert_eq!(dup_ext_blocks.metadata.query_type, "FirstExtQ");

    // Duplicate `query:` inside a single `extend schema` block: first wins.
    let dup_in_ext = TransformedSubgraph::from_sdl(
        "
        extend schema {
            query: FirstExtQ
            query: SecondExtQ
        }
        type FirstExtQ { a: Int }
        type SecondExtQ { b: Int }
        ",
    )
    .expect("transform succeeds");
    assert_eq!(dup_in_ext.metadata.query_type, "FirstExtQ");
}

#[test]
fn transform_root_repeated_schema_blocks_are_skipped() {
    // Second `schema { query: Q2 }` after `schema { query: Q1 }` is ignored.
    let two_query_schemas = TransformedSubgraph::from_sdl(
        "
        schema { query: Q1 }
        schema { query: Q2 }
        type Q1 { a: Int }
        type Q2 { b: Int }
        ",
    )
    .expect("transform succeeds");
    assert_eq!(two_query_schemas.metadata.query_type, "Q1");

    // First `schema` has only `mutation:`; second `schema` has `query: Q2`.
    // Repeated `schema` is ignored (matching artemis-core), so query falls back
    // to `"Query"` when no `extend schema { query: ... }` exists.
    let no_query_then_repeat = TransformedSubgraph::from_sdl(
        "
        schema { mutation: M }
        schema { query: Q2 }
        type M { ok: Boolean }
        type Q2 { b: Int }
        ",
    )
    .expect("transform succeeds");
    assert_eq!(no_query_then_repeat.metadata.query_type, "Query");

    // When `extend schema { query: ExtQ }` is also present alongside a first
    // `schema { mutation: M }` and a repeated `schema { query: Q2 }`, `ExtQ`
    // wins in every legal order where `schema { mutation: M }` is first.
    let s1 = "schema { mutation: M } type M { ok: Boolean }";
    let s2 = "schema { query: Q2 } type Q2 { b: Int }";
    let ext = "extend schema { query: ExtQ } type ExtQ { a: Int }";
    for order in [[ext, s1, s2], [s1, ext, s2], [s1, s2, ext]] {
        let docs = order
            .into_iter()
            .map(|src| artemis_federation::transform::parse_sdl(src).unwrap())
            .collect();
        let transformed = TransformedSubgraph::from_documents(docs).expect("transform succeeds");
        assert_eq!(
            transformed.metadata.query_type, "ExtQ",
            "ExtQ must win over repeated schema block in every order"
        );
    }

    // Valid single `schema { mutation: M }` + `extend schema { query: ExtQ }`
    // (in either order) builds cleanly end-to-end and agrees with artemis-core.
    for order in [[s1, ext], [ext, s1]] {
        let mut builder = SubgraphBuilder::new();
        for src in order {
            builder = builder.add_sdl(src);
        }
        let subgraph = builder.build().expect("valid subgraph");
        assert_eq!(subgraph.metadata().query_type, "ExtQ");
        assert_eq!(subgraph.schema().query_type_name(), "ExtQ");
    }
}
