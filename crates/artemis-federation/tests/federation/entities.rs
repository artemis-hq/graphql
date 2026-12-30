//! `_entities` routing, batching, ordering, `_Any` coercion, and error cases.

use crate::common;

use std::sync::{Arc, Mutex};

use artemis_core::{FieldError, PathSegment, Value};
use artemis_federation::{
    EntityBatchResult, EntityContext, EntityResolver, Representation, RepresentationEntityResolver,
    SelectedField, SelectionSetLookahead, Subgraph, SubgraphBuilder,
};
use common::{reps, run, run_ok};

const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@requires"])

type Query { ping: Boolean }

type A @key(fields: "id") { id: ID! name: String }
type B @key(fields: "id") { id: ID! name: String }
type C @key(fields: "id") { id: ID! }
type Stub @key(fields: "id", resolvable: false) { id: ID! }
type NotAnEntity { id: ID! }

interface Node @key(fields: "id") { id: ID! }
type N1 implements Node @key(fields: "id") { id: ID! n1: Int }
type N2 implements Node @key(fields: "id") { id: ID! n2: Int }
"#;

const Q: &str = "query($representations: [_Any!]!) { _entities(representations: $representations) { __typename ... on A { id name } ... on B { id name } ... on N1 { n1 } ... on N2 { n2 } } }";

/// Records every batch it receives and resolves each representation to
/// `{ id, name: "<type>-<id>" }`.
#[derive(Default)]
struct Recording {
    calls: Mutex<Vec<(String, Vec<String>)>>,
}

impl EntityResolver for Recording {
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> artemis_core::BoxFuture<'a, EntityBatchResult> {
        let ids: Vec<String> = representations
            .iter()
            .map(|r| {
                r.get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned()
            })
            .collect();
        self.calls
            .lock()
            .unwrap()
            .push((ctx.type_name.to_owned(), ids.clone()));
        let type_name = ctx.type_name.to_owned();
        Box::pin(async move {
            // Yield once so batches of different types genuinely interleave.
            YieldOnce(false).await;
            Ok(ids
                .into_iter()
                .map(|id| {
                    Ok(Value::object([
                        ("id", Value::from(id.as_str())),
                        ("name", Value::String(format!("{type_name}-{id}"))),
                    ])
                    .into())
                })
                .collect())
        })
    }
}

struct YieldOnce(bool);

impl std::future::Future for YieldOnce {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            std::task::Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
}

fn build(rec: &Arc<Recording>) -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(SDL)
        .entity_resolver_impl("A", Arc::clone(rec))
        .entity_resolver_impl("B", Arc::clone(rec) as Arc<dyn EntityResolver>)
        .sync_entity_resolver("Node", |_ctx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(if id.starts_with('1') {
                Value::object([
                    ("__typename", Value::from("N1")),
                    ("id", Value::from(id)),
                    ("n1", Value::Int(1)),
                ])
            } else if id.starts_with('2') {
                Value::object([
                    ("__typename", Value::from("N2")),
                    ("id", Value::from(id)),
                    ("n2", Value::Int(2)),
                ])
            } else {
                // Missing __typename on an interface entity is an error.
                Value::object([("id", Value::from(id))])
            })
        })
        .entity_resolver_impl("N1", RepresentationEntityResolver)
        .build()
        .unwrap_or_else(|e| panic!("{e}"))
}

#[test]
fn routes_by_typename_batches_per_type_and_keeps_order() {
    let rec = Arc::new(Recording::default());
    let subgraph = build(&rec);
    let json = run_ok(
        subgraph.schema(),
        Q,
        Some(&reps(
            r#"[
              { __typename: "B", id: "1" },
              { __typename: "A", id: "2" },
              { __typename: "B", id: "3" },
              { __typename: "A", id: "4" },
              { __typename: "A", id: "5" }
            ]"#,
        )),
    );
    assert_eq!(
        json,
        concat!(
            r#"{"_entities":[{"__typename":"B","id":"1","name":"B-1"},{"__typename":"A","id":"2","name":"A-2"},"#,
            r#"{"__typename":"B","id":"3","name":"B-3"},{"__typename":"A","id":"4","name":"A-4"},"#,
            r#"{"__typename":"A","id":"5","name":"A-5"}]}"#
        )
    );
    let calls = rec.calls.lock().unwrap();
    assert_eq!(
        *calls,
        vec![
            ("B".to_owned(), vec!["1".to_owned(), "3".to_owned()]),
            (
                "A".to_owned(),
                vec!["2".to_owned(), "4".to_owned(), "5".to_owned()]
            ),
        ]
    );
}

#[test]
fn large_batches_are_single_calls() {
    let rec = Arc::new(Recording::default());
    let subgraph = build(&rec);
    let list: Vec<String> = (0..1000)
        .map(|i| {
            format!(
                r#"{{ __typename: "{}", id: "{i}" }}"#,
                if i % 3 == 0 { "B" } else { "A" }
            )
        })
        .collect();
    let response = run(
        subgraph.schema(),
        Q,
        Some(&reps(&format!("[{}]", list.join(", ")))),
    );
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.unwrap();
    let items = common::field(&data, "_entities")
        .unwrap()
        .as_list()
        .unwrap();
    assert_eq!(items.len(), 1000);
    for (i, item) in items.iter().enumerate() {
        assert_eq!(
            common::field(item, "id").and_then(Value::as_str),
            Some(i.to_string().as_str())
        );
    }
    assert_eq!(rec.calls.lock().unwrap().len(), 2);
}

#[test]
fn interface_entities_resolve_to_concrete_types() {
    let rec = Arc::new(Recording::default());
    let subgraph = build(&rec);
    let response = run(
        subgraph.schema(),
        Q,
        Some(&reps(
            r#"[{ __typename: "Node", id: "1" }, { __typename: "Node", id: "2" }, { __typename: "Node", id: "3" }]"#,
        )),
    );
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"N1","n1":1},{"__typename":"N2","n2":2},null]}"#
    );
    assert_eq!(response.errors.len(), 1);
    assert!(
        response.errors[0]
            .message
            .contains("must return objects with a \"__typename\"")
    );
    assert_eq!(
        response.errors[0].path,
        vec![
            PathSegment::Field("_entities".to_owned()),
            PathSegment::Index(2)
        ]
    );
}

#[test]
fn representation_resolver_echoes_representation() {
    let rec = Arc::new(Recording::default());
    let subgraph = build(&rec);
    assert_eq!(
        run_ok(
            subgraph.schema(),
            Q,
            Some(&reps(r#"[{ __typename: "N1", id: "9", n1: 42 }]"#)),
        ),
        r#"{"_entities":[{"__typename":"N1","n1":42}]}"#
    );
}

#[test]
fn per_representation_errors_do_not_fail_the_batch() {
    let rec = Arc::new(Recording::default());
    let subgraph = build(&rec);
    let response = run(
        subgraph.schema(),
        Q,
        Some(&reps(
            r#"[
              { __typename: "A", id: "1" },
              { __typename: "Nope", id: "2" },
              { __typename: "NotAnEntity", id: "3" },
              { __typename: "Stub", id: "4" },
              { __typename: "C", id: "5" },
              { __typename: "B", id: "6" }
            ]"#,
        )),
    );
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"A-1"},null,null,null,null,{"__typename":"B","id":"6","name":"B-6"}]}"#
    );
    let summary: Vec<(String, Option<String>, usize)> = response
        .errors
        .iter()
        .map(|e| {
            let code = e
                .extensions
                .get("code")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let PathSegment::Index(i) = e.path[1] else {
                panic!("expected index path")
            };
            (e.message.clone(), code, i)
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                "Type \"Nope\" is not an entity type in this subgraph".to_owned(),
                Some("UNKNOWN_ENTITY_TYPE".to_owned()),
                1
            ),
            (
                "Type \"NotAnEntity\" is not an entity type in this subgraph".to_owned(),
                Some("UNKNOWN_ENTITY_TYPE".to_owned()),
                2
            ),
            (
                "Entity \"Stub\" is not resolvable by this subgraph (all its keys are resolvable: false)"
                    .to_owned(),
                Some("ENTITY_NOT_RESOLVABLE".to_owned()),
                3
            ),
            (
                "No entity resolver is registered for type \"C\"".to_owned(),
                Some("MISSING_ENTITY_RESOLVER".to_owned()),
                4
            ),
        ]
    );
    // Errors carry the location of the _entities field.
    assert!(response.errors.iter().all(|e| e.locations.len() == 1));
}

fn single_type(resolver: impl EntityResolver + 'static) -> Subgraph {
    SubgraphBuilder::new()
        .add_sdl(SDL)
        .entity_resolver_impl("A", resolver)
        .build()
        .unwrap()
}

struct Fixed(EntityBatchResult);

impl EntityResolver for Fixed {
    fn resolve_entities<'a>(
        &'a self,
        _ctx: EntityContext<'a>,
        _representations: Vec<Representation>,
    ) -> artemis_core::BoxFuture<'a, EntityBatchResult> {
        Box::pin(std::future::ready(self.0.clone()))
    }
}

const QA: &str = "query($representations: [_Any!]!) { _entities(representations: $representations) { ... on A { id } } }";
const TWO_AS: &str = r#"[{ __typename: "A", id: "1" }, { __typename: "A", id: "2" }]"#;

#[test]
fn whole_batch_error_fails_each_representation() {
    let subgraph = single_type(Fixed(Err(FieldError::new("database down"))));
    let response = run(subgraph.schema(), QA, Some(&reps(TWO_AS)));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null]}"#
    );
    assert_eq!(response.errors.len(), 2);
    assert!(response.errors.iter().all(|e| e.message == "database down"));
}

#[test]
fn wrong_result_count_is_an_error() {
    let subgraph = single_type(Fixed(Ok(vec![Ok(Value::object([(
        "id",
        Value::from("1"),
    )])
    .into())])));
    let response = run(subgraph.schema(), QA, Some(&reps(TWO_AS)));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null]}"#
    );
    assert_eq!(response.errors.len(), 2);
    assert!(
        response.errors[0]
            .message
            .contains("returned 1 results for 2 representations")
    );
}

#[test]
fn item_errors_and_not_found() {
    let subgraph = single_type(Fixed(Ok(vec![
        Err(FieldError::new("forbidden").with_extension("code", Value::from("FORBIDDEN"))),
        Ok(Value::Null.into()),
    ])));
    let response = run(subgraph.schema(), QA, Some(&reps(TWO_AS)));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[null,null]}"#
    );
    assert_eq!(response.errors.len(), 1);
    assert_eq!(response.errors[0].message, "forbidden");
    assert_eq!(
        response.errors[0].extensions.get("code"),
        Some(&Value::from("FORBIDDEN"))
    );

    let subgraph = single_type(Fixed(Ok(vec![
        Ok(Value::Int(1).into()),
        Ok(Value::Null.into()),
    ])));
    let response = run(subgraph.schema(), QA, Some(&reps(TWO_AS)));
    assert_eq!(response.errors.len(), 1);
    assert!(
        response.errors[0]
            .message
            .contains("must return an object or null")
    );
}

#[test]
fn any_coercion_rejects_invalid_representations() {
    let subgraph = single_type(RepresentationEntityResolver);
    for bad in [
        r"[1]",
        r#"[{ id: "1" }]"#,
        r"[{ __typename: 1 }]",
        r"[null]",
    ] {
        let response = run(subgraph.schema(), QA, Some(&reps(bad)));
        assert!(
            response.data.is_none(),
            "{bad} should fail variable coercion"
        );
        assert_eq!(response.errors.len(), 1, "{bad}");
    }
    // Inline literals are coerced too.
    let response = run(
        subgraph.schema(),
        r#"{ _entities(representations: [{ id: "1" }]) { ... on A { id } } }"#,
        None,
    );
    assert!(response.data.is_none());
    assert!(!response.errors.is_empty(), "expected at least one element");
    // Representations pass through unchanged, extra fields included.
    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{ _entities(representations: [{ __typename: "A", id: "1", name: "n", extra: [1, 2] }]) { ... on A { id name } } }"#,
            None,
        ),
        r#"{"_entities":[{"id":"1","name":"n"}]}"#
    );
}

#[test]
fn empty_representation_list() {
    let subgraph = single_type(RepresentationEntityResolver);
    assert_eq!(
        run_ok(subgraph.schema(), QA, Some(&reps("[]"))),
        r#"{"_entities":[]}"#
    );
}

#[test]
fn entity_context_exposes_request_data() {
    struct Tenant(&'static str);
    let subgraph = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", |ctx, rep| {
            let tenant = ctx.data_opt::<Tenant>().map_or("none", |t| t.0);
            assert_eq!(ctx.type_name, "A");
            assert_eq!(rep.type_name(), "A");
            assert!(ctx.schema.type_def("A").is_some());
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from(tenant));
            Ok(Value::Object(fields))
        })
        .build()
        .unwrap();
    let req = artemis_core::ExecutionRequest::new(
        r#"{ _entities(representations: [{ __typename: "A", id: "1" }]) { ... on A { name } } }"#,
    )
    .data(Tenant("acme"));
    let response = artemis_test::block_on(artemis_core::execute(subgraph.schema(), req));
    assert_eq!(
        response.data.unwrap().to_json_string(),
        r#"{"_entities":[{"name":"acme"}]}"#
    );
}

#[test]
fn async_batch_resolver_with_dataloader_style_keys() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(SDL)
        .async_entity_batch_resolver("A", |ctx, reps| {
            let key = ctx
                .schema
                .type_def("A")
                .map(|_| artemis_federation::FieldSet::parse("id").unwrap())
                .unwrap();
            let keys: Vec<Value> = reps.iter().map(|r| r.key(&key).unwrap()).collect();
            async move {
                Ok(keys
                    .into_iter()
                    .map(|k| {
                        let Value::Object(mut m) = k else {
                            unreachable!()
                        };
                        m.insert("name".to_owned(), Value::from("loaded"));
                        Ok(Value::Object(m).into())
                    })
                    .collect())
            }
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            subgraph.schema(),
            QA.replace("{ id }", "{ id name }").as_str(),
            Some(&reps(TWO_AS))
        ),
        r#"{"_entities":[{"id":"1","name":"loaded"},{"id":"2","name":"loaded"}]}"#
    );
}

fn assert_copy<T: Clone + Copy>() {}

fn selection_field_names(set: &artemis_parser::SelectionSet) -> Vec<&str> {
    set.selections
        .iter()
        .filter_map(|sel| match sel {
            artemis_parser::Selection::Field(f) => Some(f.name.as_str()),
            _ => None,
        })
        .collect()
}

fn selection_inline_types(set: &artemis_parser::SelectionSet) -> Vec<&str> {
    set.selections
        .iter()
        .filter_map(|sel| match sel {
            artemis_parser::Selection::InlineFragment(frag) => frag
                .type_condition
                .as_ref()
                .map(artemis_parser::Name::as_str),
            _ => None,
        })
        .collect()
}

fn selection_spread_names(set: &artemis_parser::SelectionSet) -> Vec<&str> {
    set.selections
        .iter()
        .filter_map(|sel| match sel {
            artemis_parser::Selection::FragmentSpread(spread) => Some(spread.name.as_str()),
            _ => None,
        })
        .collect()
}

fn assert_merged_entities_ast_ctx(ctx: EntityContext<'_>) {
    assert_eq!(ctx.field_node.name.as_str(), "_entities");
    assert!(ctx.field_node.alias.is_none());
    assert_eq!(ctx.field_nodes.len(), 2);
    assert!(std::ptr::eq(ctx.field_node, ctx.field_nodes[0]));

    let ss0 = ctx
        .field_node
        .selection_set
        .as_ref()
        .expect("selection set");
    assert_eq!(selection_field_names(ss0), ["__typename"]);
    assert_eq!(selection_inline_types(ss0), ["A", "B"]);
    assert_eq!(selection_spread_names(ss0), ["AFields"]);

    let ss1 = ctx.field_nodes[1]
        .selection_set
        .as_ref()
        .expect("merged selection set");
    assert_eq!(selection_inline_types(ss1), ["A"]);
    assert_eq!(selection_spread_names(ss1), ["BFields"]);

    assert_eq!(ctx.fragments.len(), 2);
    let a_frag = ctx.fragments.get("AFields").expect("AFields fragment");
    assert_eq!(a_frag.type_condition.as_str(), "A");
    assert_eq!(selection_field_names(&a_frag.selection_set), ["name"]);

    let b_frag = ctx.fragments.get("BFields").expect("BFields fragment");
    assert_eq!(b_frag.type_condition.as_str(), "B");
    assert_eq!(selection_field_names(&b_frag.selection_set), ["name"]);

    assert_eq!(
        ctx.operation.operation_type,
        artemis_parser::OperationType::Query
    );
    assert!(!ctx.operation.shorthand);
    assert_eq!(
        ctx.operation
            .name
            .as_ref()
            .map(artemis_parser::Name::as_str),
        Some("FetchEntities")
    );
}

const MERGED_AST_QUERY: &str = r"
    query FetchEntities($representations: [_Any!]!) {
        _entities(representations: $representations) {
            __typename
            ... on A { id }
            ... on B { id }
            ...AFields
        }
        _entities(representations: $representations) {
            ... on A { id }
            ...BFields
        }
    }
    fragment AFields on A { name }
    fragment BFields on B { name }
";

#[test]
fn entity_context_exposes_ast_on_single_type_sync_and_async() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    assert_copy::<EntityContext<'_>>();

    let checks = Arc::new(AtomicUsize::new(0));

    // Single-type sync per-item (`resolve_one_batch` -> `resolve_one_sync_per_item`).
    let c1 = Arc::clone(&checks);
    let sync_only = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", move |ctx, rep| {
            assert_merged_entities_ast_ctx(ctx);
            c1.fetch_add(1, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("sync-a"));
            Ok(Value::Object(fields))
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            sync_only.schema(),
            MERGED_AST_QUERY,
            Some(&reps(r#"[{ __typename: "A", id: "1" }]"#)),
        ),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"sync-a"}]}"#
    );
    assert_eq!(checks.swap(0, Ordering::Relaxed), 1);

    // Single-type async batch (`resolve_one_batch` -> `finish_one_batch_sync_or_async`).
    let c2 = Arc::clone(&checks);
    let async_only = SubgraphBuilder::new()
        .add_sdl(SDL)
        .async_entity_batch_resolver("B", move |ctx, reps_in| {
            assert_merged_entities_ast_ctx(ctx);
            c2.fetch_add(1, Ordering::Relaxed);
            async move {
                Ok(reps_in
                    .into_iter()
                    .map(|rep| {
                        let mut fields = rep.into_fields();
                        fields.insert("name".to_owned(), Value::from("async-b"));
                        Ok(Value::Object(fields).into())
                    })
                    .collect())
            }
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            async_only.schema(),
            MERGED_AST_QUERY,
            Some(&reps(r#"[{ __typename: "B", id: "2" }]"#)),
        ),
        r#"{"_entities":[{"__typename":"B","id":"2","name":"async-b"}]}"#
    );
    assert_eq!(checks.load(Ordering::Relaxed), 1);
}

#[test]
fn entity_context_exposes_ast_on_multi_type_batches() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let checks = Arc::new(AtomicUsize::new(0));

    // Multi-type mixed sync + async batch (`resolve_many_batches`).
    let c3a = Arc::clone(&checks);
    let c3b = Arc::clone(&checks);
    let mixed = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", move |ctx, rep| {
            assert_merged_entities_ast_ctx(ctx);
            c3a.fetch_add(1, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("mixed-a"));
            Ok(Value::Object(fields))
        })
        .async_entity_batch_resolver("B", move |ctx, reps_in| {
            assert_merged_entities_ast_ctx(ctx);
            c3b.fetch_add(1, Ordering::Relaxed);
            async move {
                Ok(reps_in
                    .into_iter()
                    .map(|rep| {
                        let mut fields = rep.into_fields();
                        fields.insert("name".to_owned(), Value::from("mixed-b"));
                        Ok(Value::Object(fields).into())
                    })
                    .collect())
            }
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            mixed.schema(),
            MERGED_AST_QUERY,
            Some(&reps(
                r#"[{ __typename: "A", id: "1" }, { __typename: "B", id: "2" }]"#,
            )),
        ),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"mixed-a"},{"__typename":"B","id":"2","name":"mixed-b"}]}"#
    );
    assert_eq!(checks.swap(0, Ordering::Relaxed), 2);

    // Multi-type all sync per-item (`resolve_many_all_sync_per_item`).
    let c4a = Arc::clone(&checks);
    let c4b = Arc::clone(&checks);
    let all_sync = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", move |ctx, rep| {
            assert_merged_entities_ast_ctx(ctx);
            c4a.fetch_add(1, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("all-sync-a"));
            Ok(Value::Object(fields))
        })
        .sync_entity_resolver("B", move |ctx, rep| {
            assert_merged_entities_ast_ctx(ctx);
            c4b.fetch_add(1, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("all-sync-b"));
            Ok(Value::Object(fields))
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            all_sync.schema(),
            MERGED_AST_QUERY,
            Some(&reps(
                r#"[{ __typename: "A", id: "1" }, { __typename: "B", id: "2" }]"#,
            )),
        ),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"all-sync-a"},{"__typename":"B","id":"2","name":"all-sync-b"}]}"#
    );
    assert_eq!(checks.load(Ordering::Relaxed), 2);
}

struct AstFallbackResolver {
    checks: Arc<std::sync::atomic::AtomicUsize>,
}

impl EntityResolver for AstFallbackResolver {
    fn is_sync_per_item(&self) -> bool {
        true
    }

    fn resolve_entity_sync(
        &self,
        ctx: EntityContext<'_>,
        representation: Representation,
    ) -> Result<Result<artemis_core::ResolvedValue, FieldError>, Representation> {
        assert_merged_entities_ast_ctx(ctx);
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(representation)
    }

    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> artemis_core::BoxFuture<'a, EntityBatchResult> {
        assert_merged_entities_ast_ctx(ctx);
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(std::future::ready(Ok(representations
            .into_iter()
            .map(|rep| {
                let mut fields = rep.into_fields();
                fields.insert("name".to_owned(), Value::from("fallback-a"));
                Ok(Value::Object(fields).into())
            })
            .collect())))
    }
}

#[test]
fn entity_context_exposes_ast_on_multi_type_sync_fallback() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let checks = Arc::new(AtomicUsize::new(0));
    let cb = Arc::clone(&checks);
    let fallback = SubgraphBuilder::new()
        .add_sdl(SDL)
        .entity_resolver_impl(
            "A",
            AstFallbackResolver {
                checks: Arc::clone(&checks),
            },
        )
        .sync_entity_resolver("B", move |ctx, rep| {
            assert_merged_entities_ast_ctx(ctx);
            cb.fetch_add(1, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("after-fallback-b"));
            Ok(Value::Object(fields))
        })
        .build()
        .unwrap();
    assert_eq!(
        run_ok(
            fallback.schema(),
            MERGED_AST_QUERY,
            Some(&reps(
                r#"[{ __typename: "A", id: "1" }, { __typename: "B", id: "2" }]"#,
            )),
        ),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"fallback-a"},{"__typename":"B","id":"2","name":"after-fallback-b"}]}"#
    );
    assert_eq!(checks.load(Ordering::Relaxed), 3);
}

#[test]
fn entity_context_exposes_shorthand_aliased_operation() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let ran = Arc::new(AtomicBool::new(false));
    let ran_clone = Arc::clone(&ran);
    let subgraph = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", move |ctx, rep| {
            assert_eq!(ctx.field_node.name.as_str(), "_entities");
            assert_eq!(
                ctx.field_node
                    .alias
                    .as_ref()
                    .map(artemis_parser::Name::as_str),
                Some("ents")
            );
            assert_eq!(ctx.field_nodes.len(), 1);
            assert!(ctx.fragments.is_empty());
            assert_eq!(
                ctx.operation.operation_type,
                artemis_parser::OperationType::Query
            );
            assert!(ctx.operation.shorthand);
            assert!(ctx.operation.name.is_none());
            ran_clone.store(true, Ordering::Relaxed);
            let mut fields = rep.into_fields();
            fields.insert("name".to_owned(), Value::from("shorthand"));
            Ok(Value::Object(fields))
        })
        .build()
        .unwrap();

    assert_eq!(
        run_ok(
            subgraph.schema(),
            r#"{ ents: _entities(representations: [{ __typename: "A", id: "1" }]) { ... on A { id name } } }"#,
            None,
        ),
        r#"{"ents":[{"id":"1","name":"shorthand"}]}"#
    );
    assert!(ran.load(Ordering::Relaxed));
}

const LOOKAHEAD_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

    type Query { ping: Boolean }
    type Nested { leaf: String }

    type A @key(fields: "id") {
        id: ID!
        name: String
        secretA: String
        skippedA: String
        nested: Nested
    }
    type B @key(fields: "id") {
        id: ID!
        name: String
        secretB: String
    }

    interface Node @key(fields: "id") {
        id: ID!
        common: String
    }
    type N1 implements Node @key(fields: "id") {
        id: ID!
        common: String
        n1: Int
    }
    type N2 implements Node @key(fields: "id") {
        id: ID!
        common: String
        n2: Int
    }
"#;

fn resolve_lookahead_a(ctx: EntityContext<'_>, rep: Representation) -> Value {
    let ss = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "A");
    assert_eq!(ss.field_nodes().len(), 2);

    // `A` sees `__typename`, `id`, `name`, `secretA`, and `nested/leaf`,
    // while excluding `skippedA` (`@skip`) and sibling `B` fields.
    assert!(ss.contains("__typename"));
    assert!(ss.contains("id"));
    assert!(ss.contains("name"));
    assert!(ss.contains("secretA"));
    assert!(ss.contains("nested/leaf"));
    assert!(!ss.contains("skippedA"));
    assert!(!ss.contains("secretB"));
    assert!(!ss.contains("n1"));

    let nested_field = ss
        .immediate_fields()
        .into_iter()
        .find(|f| f.name() == "nested")
        .expect("nested field");
    assert!(nested_field.selection_set().contains("leaf"));

    // Standalone constructor scoped to `_Entity` union sees across types.
    let union_ss = SelectionSetLookahead::new(
        ctx.schema,
        ctx.field_nodes,
        "_Entity",
        ctx.fragments,
        ctx.variables,
    );
    assert!(union_ss.contains_for_type("A", "secretA"));
    assert!(union_ss.contains_for_type("B", "secretB"));
    assert!(!union_ss.contains_for_type("B", "secretA"));

    let mut fields = rep.into_fields();
    fields.insert("name".to_owned(), Value::from("a-name"));
    if ss.contains("secretA") {
        fields.insert("secretA".to_owned(), Value::from("a-secret"));
    }
    if ss.contains("nested/leaf") {
        fields.insert(
            "nested".to_owned(),
            Value::object([("leaf", Value::from("leaf-val"))]),
        );
    }
    Value::Object(fields)
}

fn resolve_lookahead_node(ctx: EntityContext<'_>, rep: Representation) -> Value {
    let ss = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "Node");
    // `Node` sees interface fields plus `N1`/`N2` fragments, excluding `A`/`B`.
    assert!(ss.contains("common"));
    assert!(ss.contains("n1"));
    assert!(ss.contains("n2"));
    assert!(!ss.contains("secretA"));

    let n1_names: Vec<_> = ss
        .immediate_fields_for_type("N1")
        .into_iter()
        .map(|f| f.name())
        .collect();
    assert_eq!(n1_names, vec!["__typename", "common", "n1"]);
    assert!(ss.contains_for_type("N1", "n1"));
    assert!(!ss.contains_for_type("N1", "n2"));
    assert!(ss.contains_for_type("N2", "n2"));
    assert!(!ss.contains_for_type("N2", "n1"));

    let _: Option<SelectedField<'_>> = ss.immediate_fields().into_iter().next();

    let mut fields = rep.into_fields();
    fields.insert("__typename".to_owned(), Value::from("N1"));
    fields.insert("common".to_owned(), Value::from("shared"));
    fields.insert("n1".to_owned(), Value::Int(11));
    Value::Object(fields)
}

#[test]
fn entity_context_selection_set_lookahead_on_entities() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(LOOKAHEAD_SDL)
        .sync_entity_resolver("A", |ctx, rep| Ok(resolve_lookahead_a(ctx, rep)))
        .async_entity_batch_resolver("B", |ctx, reps_in| {
            let ss = ctx.selection_set();
            assert_eq!(ss.parent_return_type(), "B");
            assert!(ss.contains("id"));
            assert!(ss.contains("secretB"));
            assert!(!ss.contains("secretA"));
            assert!(!ss.contains("nested/leaf"));
            async move {
                Ok(reps_in
                    .into_iter()
                    .map(|rep| {
                        let mut fields = rep.into_fields();
                        fields.insert("secretB".to_owned(), Value::from("b-secret"));
                        Ok(Value::Object(fields).into())
                    })
                    .collect())
            }
        })
        .sync_entity_resolver("Node", |ctx, rep| Ok(resolve_lookahead_node(ctx, rep)))
        .build()
        .expect("subgraph builds");

    let query = r"
        query LookaheadEntities(
            $representations: [_Any!]!
            $includeA: Boolean!
            $skipSecretA: Boolean!
        ) {
            _entities(representations: $representations) {
                __typename
                ... on A {
                    id
                    name
                    skippedA @skip(if: true)
                    nested { leaf }
                }
                ... on B {
                    id
                }
                ... on Node {
                    common
                }
                ... on N1 { n1 }
            }
            _entities(representations: $representations) {
                ...AExtra @include(if: $includeA)
                ...BExtra
                ... on N2 { n2 }
            }
        }
        fragment AExtra on A {
            secretA @skip(if: $skipSecretA)
        }
        fragment BExtra on B {
            secretB
        }
    ";

    let vars = r#"{
        representations: [
            { __typename: "A", id: "1" },
            { __typename: "B", id: "2" },
            { __typename: "Node", id: "3" }
        ],
        includeA: true,
        skipSecretA: false
    }"#;

    assert_eq!(
        run_ok(subgraph.schema(), query, Some(vars)),
        concat!(
            r#"{"_entities":["#,
            r#"{"__typename":"A","id":"1","name":"a-name","nested":{"leaf":"leaf-val"},"secretA":"a-secret"},"#,
            r#"{"__typename":"B","id":"2","secretB":"b-secret"},"#,
            r#"{"__typename":"N1","common":"shared","n1":11}"#,
            r#"]}"#,
        )
    );
}

#[test]
fn entity_resolver_registry_and_default_entity_resolver() {
    use artemis_federation::{EntityResolverRegistry, SyncEntityResolver};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean }
        type A @key(fields: "id") { id: ID! via: String! }
        type B @key(fields: "id") { id: ID! via: String! }
        type C @key(fields: "id") { id: ID! via: String! }
    "#;

    let mut reg = EntityResolverRegistry::new();
    assert!(reg.is_empty());
    reg.set_default(SyncEntityResolver(
        |ctx: EntityContext<'_>, rep: Representation| {
            let mut fields = rep.into_fields();
            fields.insert(
                "via".to_owned(),
                Value::from(format!("default:{}", ctx.type_name)),
            );
            Ok(Value::Object(fields))
        },
    ));
    assert!(!reg.is_empty());
    assert!(reg.default_resolver().is_some());
    assert_eq!(reg.len(), 0);
    assert!(reg.get("A").is_some());

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);
    let sg = SubgraphBuilder::new()
        .add_sdl(sdl)
        .require_entity_resolvers(true)
        .default_entity_resolver(SyncEntityResolver(
            move |ctx: EntityContext<'_>, rep: Representation| {
                calls_ref.fetch_add(1, Ordering::Relaxed);
                let mut fields = rep.into_fields();
                fields.insert(
                    "via".to_owned(),
                    Value::from(format!("default:{}", ctx.type_name)),
                );
                Ok(Value::Object(fields))
            },
        ))
        .sync_entity_resolver("B", |_ctx, rep| {
            let mut fields = rep.into_fields();
            fields.insert("via".to_owned(), Value::from("override:B"));
            Ok(Value::Object(fields))
        })
        .build()
        .expect("default entity resolver satisfies require_entity_resolvers");

    let q = r"query($representations: [_Any!]!) {
        _entities(representations: $representations) {
            __typename
            ... on A { id via }
            ... on B { id via }
            ... on C { id via }
        }
    }";
    let vars = r#"[
        { __typename: "A", id: "1" },
        { __typename: "B", id: "2" },
        { __typename: "C", id: "3" }
    ]"#;
    assert_eq!(
        run_ok(sg.schema(), q, Some(&reps(vars))),
        r#"{"_entities":[{"__typename":"A","id":"1","via":"default:A"},{"__typename":"B","id":"2","via":"override:B"},{"__typename":"C","id":"3","via":"default:C"}]}"#
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn subgraph_entity_resolver_for_types() {
    use artemis_federation::SyncEntityResolver;

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean }
        type A @key(fields: "id") { id: ID! via: String! }
        type B @key(fields: "id") { id: ID! via: String! }
        type C @key(fields: "id") { id: ID! via: String! }
    "#;
    let q = r"query($representations: [_Any!]!) {
        _entities(representations: $representations) {
            __typename
            ... on A { id via }
            ... on B { id via }
            ... on C { id via }
        }
    }";
    let vars = r#"[
        { __typename: "A", id: "1" },
        { __typename: "B", id: "2" },
        { __typename: "C", id: "3" }
    ]"#;

    let shared = Arc::new(SyncEntityResolver(
        |ctx: EntityContext<'_>, rep: Representation| {
            let mut fields = rep.into_fields();
            fields.insert(
                "via".to_owned(),
                Value::from(format!("shared:{}", ctx.type_name)),
            );
            Ok(Value::Object(fields))
        },
    ));
    let err = SubgraphBuilder::new()
        .add_sdl(sdl)
        .require_entity_resolvers(true)
        .entity_resolver_for_types(["A", "B"], Arc::clone(&shared))
        .build()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert!(err.diagnostics[0].message.contains("\"C\""), "{err}");

    let sg2 = SubgraphBuilder::new()
        .add_sdl(sdl)
        .require_entity_resolvers(true)
        .entity_resolver_for_types(["A", "B"], shared)
        .sync_entity_resolver("C", |_ctx, rep| {
            let mut fields = rep.into_fields();
            fields.insert("via".to_owned(), Value::from("single:C"));
            Ok(Value::Object(fields))
        })
        .build()
        .expect("all types covered");
    assert_eq!(
        run_ok(sg2.schema(), q, Some(&reps(vars))),
        r#"{"_entities":[{"__typename":"A","id":"1","via":"shared:A"},{"__typename":"B","id":"2","via":"shared:B"},{"__typename":"C","id":"3","via":"single:C"}]}"#
    );
}

#[test]
fn registry_register_for_types_replaces_and_wins_over_the_default() {
    use artemis_federation::{
        DiagnosticCode, EntityResolverRegistry, RepresentationEntityResolver,
    };

    let resolver = || -> Arc<dyn EntityResolver> { Arc::new(Recording::default()) };
    let (first, second, default) = (resolver(), resolver(), resolver());
    let mut reg = EntityResolverRegistry::new();
    reg.register_for_types(Vec::<String>::new(), Arc::clone(&first));
    assert!(reg.is_empty());

    reg.set_default(Arc::clone(&default))
        .register_for_types(["A", "B"], Arc::clone(&first))
        .register_for_types(["B"], Arc::clone(&second));
    assert_eq!(reg.len(), 2);
    assert_eq!(reg.type_names().collect::<Vec<_>>(), ["A", "B"]);
    for (name, expected) in [("A", &first), ("B", &second), ("C", &default)] {
        assert!(Arc::ptr_eq(reg.get(name).unwrap(), expected), "{name}");
    }

    // A default does not excuse registering a type that is not an entity.
    let err = SubgraphBuilder::new()
        .add_sdl("type Query { ping: Boolean } type A @key(fields: \"id\") { id: ID! }")
        .default_entity_resolver(RepresentationEntityResolver)
        .entity_resolver_for_types(["A", "Nope"], RepresentationEntityResolver)
        .build()
        .unwrap_err();
    assert_eq!(err.diagnostics.len(), 1, "{err}");
    assert_eq!(err.diagnostics[0].code, DiagnosticCode::UnknownEntityType);
}

#[test]
fn entity_context_data_and_local_accept_wrapped_arc() {
    #[derive(Debug, PartialEq, Eq)]
    struct Svc(&'static str);
    #[derive(Debug, PartialEq, Eq)]
    struct Tag(&'static str);

    let svc = Arc::new(Svc("fed-svc"));
    let tag = Arc::new(Tag("fed-tag"));
    let svc_check = Arc::clone(&svc);
    let tag_check = Arc::clone(&tag);

    let subgraph = SubgraphBuilder::new()
        .add_sdl(SDL)
        .sync_entity_resolver("A", move |ctx, rep| {
            assert_eq!(ctx.data_opt::<Svc>(), Some(&Svc("fed-svc")));
            assert!(Arc::ptr_eq(
                &ctx.data_arc::<Svc>().expect("entity data_arc"),
                &svc_check
            ));
            assert_eq!(ctx.local_opt::<Tag>(), Some(&Tag("fed-tag")));
            assert!(Arc::ptr_eq(
                &ctx.local_arc::<Tag>().expect("entity local_arc"),
                &tag_check
            ));
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("ok")),
            ]))
        })
        .build()
        .expect("subgraph builds");

    let mut vars = artemis_core::OrderedMap::new();
    vars.insert(
        "representations".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("A")),
            ("id", Value::from("1")),
        ])]),
    );
    let req = artemis_core::ExecutionRequest::new(Q)
        .variables(vars)
        .data(svc)
        .local(tag);
    let resp = artemis_test::block_on(artemis_core::execute(subgraph.schema(), req));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"A","id":"1","name":"ok"}]}"#
    );
}

#[tokio::test]
async fn shared_str_representations_key_extraction_and_entity_resolution() {
    use artemis_core::{ExecutionRequest, OrderedMap, execute};
    use artemis_federation::{FieldSet, coerce_any};

    let product_ty: Arc<str> = Arc::from("Product");
    let sku_arc: Arc<str> = Arc::from("sku-1");
    let name_arc: Arc<str> = Arc::from("Widget");
    let wrong_ty: Arc<str> = Arc::from("Other");

    // coerce_any accepts Value::SharedStr __typename and rejects Enum.
    let rep_val = Value::object([
        ("__typename", Value::SharedStr(Arc::clone(&product_ty))),
        ("sku", Value::SharedStr(Arc::clone(&sku_arc))),
    ]);
    assert!(coerce_any(&rep_val).is_ok());
    assert!(
        coerce_any(&Value::object([(
            "__typename",
            Value::Enum("Product".into()),
        )]))
        .is_err()
    );

    // Representation::new + FieldSet::select (including inline fragment) preserve SharedStr
    // and match Value::String keys via symmetric PartialEq.
    let rep = Representation::new(rep_val.clone()).expect("valid representation");
    assert_eq!(rep.type_name(), "Product");
    let key_fs = FieldSet::parse("... on Product { sku }").expect("valid fieldset");
    let extracted = rep.key(&key_fs).expect("extracted key");
    assert!(
        matches!(extracted.as_object().and_then(|m| m.get("sku")), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &sku_arc))
    );
    assert_eq!(extracted, Value::object([("sku", Value::from("sku-1"))]));

    // Full _entities execution with SharedStr representation fields and SharedStr __typename.
    let (ok_ty, ok_name, bad_ty) = (
        Arc::clone(&product_ty),
        Arc::clone(&name_arc),
        Arc::clone(&wrong_ty),
    );
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Product @key(fields: "sku") { sku: ID! name: String! }
            type Other @key(fields: "id") { id: ID! }
            "#,
        )
        .sync_entity_resolver("Product", move |_ctx, rep| {
            let sku = rep.get("sku").cloned().unwrap_or(Value::Null);
            if sku.as_str() == Some("bad") {
                return Ok(Value::object([
                    ("__typename", Value::SharedStr(Arc::clone(&bad_ty))),
                    ("sku", sku),
                ]));
            }
            Ok(Value::object([
                ("__typename", Value::SharedStr(Arc::clone(&ok_ty))),
                ("sku", sku),
                ("name", Value::SharedStr(Arc::clone(&ok_name))),
            ]))
        })
        .sync_entity_resolver("Other", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("valid subgraph");

    let mut vars = OrderedMap::from_iter([("reps".to_owned(), Value::List(vec![rep_val]))]);
    let q = "query($reps: [_Any!]!) { _entities(representations: $reps) { __typename ... on Product { sku name } } }";
    let ok_response = execute(subgraph.schema(), ExecutionRequest::new(q).variables(vars)).await;
    assert!(ok_response.errors.is_empty(), "{:?}", ok_response.errors);
    let prod = ok_response
        .data
        .as_ref()
        .unwrap()
        .as_object()
        .unwrap()
        .get("_entities")
        .unwrap()
        .as_list()
        .unwrap()[0]
        .as_object()
        .unwrap();
    assert!(
        matches!(prod.get("__typename"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &product_ty))
    );
    assert!(matches!(prod.get("sku"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &sku_arc)));
    assert!(matches!(prod.get("name"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &name_arc)));
    assert_eq!(
        ok_response.to_json_string(),
        r#"{"data":{"_entities":[{"__typename":"Product","sku":"sku-1","name":"Widget"}]}}"#
    );

    // Impossible type returned with Value::SharedStr __typename is caught and reported.
    vars = OrderedMap::from_iter([(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::SharedStr(Arc::clone(&product_ty))),
            ("sku", Value::shared_str("bad")),
        ])]),
    )]);
    let bad_resp = execute(subgraph.schema(), ExecutionRequest::new(q).variables(vars)).await;
    assert_eq!(bad_resp.errors.len(), 1);
    assert!(
        bad_resp.errors[0].message.contains("\"Other\""),
        "{:?}",
        bad_resp.errors
    );
}

#[tokio::test]
async fn subgraph_builder_sync_resolver_impl_resolves_entity_field() {
    use artemis_core::{ExecutionRequest, ResolveContext, SyncFieldResolver, execute};

    struct TagSyncResolver(&'static str);

    impl SyncFieldResolver for TagSyncResolver {
        fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            let id = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("root");
            Ok(Value::String(format!("{}:{id}", self.0)))
        }
    }

    let resolver = Arc::new(TagSyncResolver("tag"));
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: String! }
            type User @key(fields: "id") { id: ID! tag: String! }
            "#,
        )
        .sync_resolver_impl("Query", "ping", Arc::clone(&resolver))
        .sync_resolver_impl("User", "tag", Arc::clone(&resolver))
        .sync_entity_resolver("User", |_ctx, rep| Ok(rep.into_value()))
        .build()
        .expect("valid subgraph");

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            r#"{ ping _entities(representations: [{ __typename: "User", id: "42" }]) { ... on User { id tag } } }"#,
        ),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"ping":"tag:root","_entities":[{"id":"42","tag":"tag:42"}]}"#
    );
}

#[tokio::test]
async fn subgraph_builder_default_type_resolver_and_impl() {
    use std::borrow::Cow;

    use artemis_core::{ExecutionRequest, RequestData, TypeResolver, execute};

    struct KindTypeResolver;
    impl TypeResolver for KindTypeResolver {
        fn resolve_type(
            &self,
            _value: &Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<String> {
            panic!("expected resolve_type_cow fast path");
        }

        fn resolve_type_cow<'v>(
            &self,
            value: &'v Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<Cow<'v, str>> {
            value
                .as_object()
                .and_then(|o| o.get("kind"))
                .and_then(Value::as_str)
                .map(Cow::Borrowed)
        }
    }

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            node: Node
            hit: Hit
        }
        interface Node { id: ID! }
        union Hit = User | Post
        type User implements Node @key(fields: "id") { id: ID! name: String! }
        type Post implements Node @key(fields: "id") { id: ID! title: String! }
    "#;

    let query = r"{
        node { __typename id ... on User { name } }
        hit { __typename ... on Post { title } }
    }";

    // Closure form: `default_type_resolver`
    let subgraph_fn = SubgraphBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "node", |_| {
            Ok(Value::object([
                ("kind", Value::from("User")),
                ("id", Value::from("1")),
                ("name", Value::from("Ada")),
            ]))
        })
        .sync_resolver("Query", "hit", |_| {
            Ok(Value::object([
                ("kind", Value::from("Post")),
                ("id", Value::from("2")),
                ("title", Value::from("Hello")),
            ]))
        })
        .default_type_resolver(|val, _, _| {
            val.as_object()
                .and_then(|o| o.get("kind"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .build()
        .expect("valid subgraph");

    let resp_fn = execute(subgraph_fn.schema(), ExecutionRequest::new(query)).await;
    assert!(resp_fn.errors.is_empty(), "{:?}", resp_fn.errors);
    assert_eq!(
        resp_fn.data.unwrap().to_json_string(),
        r#"{"node":{"__typename":"User","id":"1","name":"Ada"},"hit":{"__typename":"Post","title":"Hello"}}"#
    );

    // Trait form: `default_type_resolver_impl` (zero-alloc `resolve_type_cow`)
    let subgraph_impl = SubgraphBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "node", |_| {
            Ok(Value::object([
                ("kind", Value::from("User")),
                ("id", Value::from("1")),
                ("name", Value::from("Ada")),
            ]))
        })
        .sync_resolver("Query", "hit", |_| {
            Ok(Value::object([
                ("kind", Value::from("Post")),
                ("id", Value::from("2")),
                ("title", Value::from("Hello")),
            ]))
        })
        .default_type_resolver_impl(KindTypeResolver)
        .build()
        .expect("valid subgraph");

    let resp_impl = execute(subgraph_impl.schema(), ExecutionRequest::new(query)).await;
    assert!(resp_impl.errors.is_empty(), "{:?}", resp_impl.errors);
    assert_eq!(
        resp_impl.data.unwrap().to_json_string(),
        r#"{"node":{"__typename":"User","id":"1","name":"Ada"},"hit":{"__typename":"Post","title":"Hello"}}"#
    );
}

#[tokio::test]
async fn default_type_resolver_exempts_federation_entity_union() {
    use artemis_core::{ExecutionRequest, RequestData, ResolverRegistry, execute};

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { hit: Hit }
        union Hit = Product | User
        type Product @key(fields: "id") { id: ID! kind: String! }
        type User @key(fields: "id") { id: ID! name: String! }
    "#;

    let subgraph = SubgraphBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "hit", |_| {
            Ok(Value::object([
                ("kind", Value::from("User")),
                ("id", Value::from("u1")),
                ("name", Value::from("Ada")),
            ]))
        })
        .sync_entity_resolver("Product", |_ctx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            let kind = if id == "1" { "User" } else { "PHYSICAL" };
            Ok(Value::object([
                ("id", Value::from(id)),
                ("kind", Value::from(kind)),
            ]))
        })
        .default_type_resolver(|val, _, _| {
            val.as_object()
                .and_then(|o| o.get("kind"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .build()
        .expect("valid subgraph");

    let query = r#"{
        hit { __typename ... on User { name } }
        _entities(representations: [
            { __typename: "Product", id: "1" },
            { __typename: "Product", id: "2" }
        ]) {
            __typename
            ... on Product { id kind }
        }
    }"#;

    let resp = execute(subgraph.schema(), ExecutionRequest::new(query)).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"hit":{"__typename":"User","name":"Ada"},"_entities":[{"__typename":"Product","id":"1","kind":"User"},{"__typename":"Product","id":"2","kind":"PHYSICAL"}]}"#
    );

    let mut req_resolvers = ResolverRegistry::new();
    req_resolvers.register_default_type_resolver(|_, _, _| Some("User".to_owned()));
    let req_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(query).resolvers(Arc::new(req_resolvers)),
    )
    .await;
    assert!(req_resp.errors.is_empty(), "{:?}", req_resp.errors);
    assert_eq!(
        req_resp.data.unwrap().to_json_string(),
        r#"{"hit":{"__typename":"User","name":"Ada"},"_entities":[{"__typename":"Product","id":"1","kind":"User"},{"__typename":"Product","id":"2","kind":"PHYSICAL"}]}"#
    );

    let custom_entity_subgraph = SubgraphBuilder::new()
        .add_sdl(sdl)
        .sync_entity_resolver("Product", |_ctx, _rep| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("name", Value::from("Overridden")),
            ]))
        })
        .type_resolver_impl(
            "_Entity",
            artemis_core::FnTypeResolver(|_: &Value, _: &str, _: &RequestData| {
                Some("User".to_owned())
            }),
        )
        .build()
        .expect("valid subgraph");

    let custom_resp = execute(
        custom_entity_subgraph.schema(),
        ExecutionRequest::new(
            r#"{ _entities(representations: [{ __typename: "Product", id: "1" }]) { __typename ... on User { name } } }"#,
        ),
    )
    .await;
    assert!(custom_resp.errors.is_empty(), "{:?}", custom_resp.errors);
    assert_eq!(
        custom_resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"__typename":"User","name":"Overridden"}]}"#
    );
}

#[tokio::test]
async fn subgraph_resolvers_mut_and_set_entity_resolvers() {
    use artemis_core::{ExecutionRequest, execute};
    use artemis_federation::EntityResolverRegistry;

    let mut subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: String! }
            type User @key(fields: "id") { id: ID! name: String! }
            "#,
        )
        .build()
        .expect("valid subgraph");

    subgraph
        .resolvers_mut()
        .register_sync_resolver("Query", "ping", |_| Ok(Value::from("wired")));
    let mut entities = EntityResolverRegistry::new();
    entities.register_sync("User", |_ctx, rep| {
        let id = rep.get("id").cloned().unwrap_or(Value::Null);
        Ok(Value::object([
            ("id", id),
            ("name", Value::from("Wired User")),
        ]))
    });
    subgraph.set_entity_resolvers(entities);

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            r#"{ ping _entities(representations: [{ __typename: "User", id: "5" }]) { ... on User { id name } } }"#,
        ),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"ping":"wired","_entities":[{"id":"5","name":"Wired User"}]}"#
    );
}
