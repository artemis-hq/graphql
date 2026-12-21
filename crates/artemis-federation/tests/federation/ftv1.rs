//! Integration tests for Apollo federated tracing (`ftv1`), decoding every
//! produced `extensions.ftv1` string with independent `base64` + `prost`
//! decoders whose message definitions mirror `reports.proto` and
//! `google/protobuf/timestamp.proto`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use artemis_core::{
    ExecutionRequest, ExecutionResponse, FieldError, PathSegment, Value, execute,
    execute_incremental, subscribe, subscription,
};
use artemis_federation::{
    FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingInstrumentation, FederatedTracingOptions,
    FederatedTracingRequest, Ftv1Node, Ftv1NodeId, Ftv1Trace, SubgraphBuilder,
    decode_ftv1 as decode_ftv1_public,
};
use base64::Engine as _;
use prost::Message as _;

// ---------------------------------------------------------------------------
// Independent `prost` decoder matching Apollo's `reports.proto`
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoTimestamp {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoLocation {
    #[prost(uint32, tag = "1")]
    line: u32,
    #[prost(uint32, tag = "2")]
    column: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoError {
    #[prost(string, tag = "1")]
    message: String,
    #[prost(message, repeated, tag = "2")]
    location: Vec<ProtoLocation>,
    #[prost(uint64, tag = "3")]
    time_ns: u64,
    #[prost(string, tag = "4")]
    json: String,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum ProtoNodeId {
    #[prost(string, tag = "1")]
    ResponseName(String),
    #[prost(uint32, tag = "2")]
    Index(u32),
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoNode {
    #[prost(oneof = "ProtoNodeId", tags = "1, 2")]
    id: Option<ProtoNodeId>,
    #[prost(string, tag = "14")]
    original_field_name: String,
    #[prost(string, tag = "3")]
    r#type: String,
    #[prost(string, tag = "13")]
    parent_type: String,
    #[prost(uint64, tag = "8")]
    start_time: u64,
    #[prost(uint64, tag = "9")]
    end_time: u64,
    #[prost(message, repeated, tag = "11")]
    error: Vec<ProtoError>,
    #[prost(message, repeated, tag = "12")]
    child: Vec<ProtoNode>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ProtoTrace {
    #[prost(message, optional, tag = "4")]
    start_time: Option<ProtoTimestamp>,
    #[prost(message, optional, tag = "3")]
    end_time: Option<ProtoTimestamp>,
    #[prost(uint64, tag = "11")]
    duration_ns: u64,
    #[prost(message, optional, tag = "14")]
    root: Option<ProtoNode>,
}

fn assert_node_matches_prost(actual: &Ftv1Node, expected: &ProtoNode) {
    match (&actual.id, &expected.id) {
        (None, None) => {}
        (Some(Ftv1NodeId::ResponseName(a)), Some(ProtoNodeId::ResponseName(b))) => {
            assert_eq!(a, b);
        }
        (Some(Ftv1NodeId::Index(a)), Some(ProtoNodeId::Index(b))) => assert_eq!(a, b),
        (a, b) => panic!("node id mismatch: public={a:?}, prost={b:?}"),
    }
    assert_eq!(actual.original_field_name, expected.original_field_name);
    assert_eq!(actual.field_type, expected.r#type);
    assert_eq!(actual.parent_type, expected.parent_type);
    assert_eq!(actual.start_time, expected.start_time);
    assert_eq!(actual.end_time, expected.end_time);
    assert_eq!(actual.errors.len(), expected.error.len());
    for (ae, pe) in actual.errors.iter().zip(&expected.error) {
        assert_eq!(ae.message, pe.message);
        assert_eq!(ae.time_ns, pe.time_ns);
        assert_eq!(ae.json, pe.json);
        assert_eq!(ae.locations.len(), pe.location.len());
        for (al, pl) in ae.locations.iter().zip(&pe.location) {
            assert_eq!(al.line, pl.line);
            assert_eq!(al.column, pl.column);
        }
    }
    assert_eq!(actual.children.len(), expected.child.len());
    for (ac, pc) in actual.children.iter().zip(&expected.child) {
        assert_node_matches_prost(ac, pc);
    }
}

fn assert_public_decoder_matches_prost(encoded: &str, expected: &ProtoTrace) -> Ftv1Trace {
    let actual = decode_ftv1_public(encoded)
        .expect("public artemis_federation::decode_ftv1 must decode emitted ftv1 trace");
    assert_eq!(
        actual.start_time.map(|t| (t.seconds, t.nanos)),
        expected.start_time.as_ref().map(|t| (t.seconds, t.nanos))
    );
    assert_eq!(
        actual.end_time.map(|t| (t.seconds, t.nanos)),
        expected.end_time.as_ref().map(|t| (t.seconds, t.nanos))
    );
    assert_eq!(actual.duration_ns, expected.duration_ns);
    match (&actual.root, &expected.root) {
        (Some(ar), Some(pr)) => assert_node_matches_prost(ar, pr),
        (None, None) => {}
        (a, b) => panic!("root presence mismatch: public={a:?}, prost={b:?}"),
    }
    actual
}

fn decode_ftv1(resp: &ExecutionResponse) -> ProtoTrace {
    let encoded = resp
        .extensions
        .get(FEDERATED_TRACING_EXTENSION_KEY)
        .and_then(Value::as_str)
        .expect("response must contain string extensions.ftv1");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("extensions.ftv1 must be valid standard base64");
    let prost_trace =
        ProtoTrace::decode(bytes.as_slice()).expect("extensions.ftv1 must decode as reports.Trace");
    // Verify the crate's own public decoder matches `prost` field-for-field on every test.
    let _ = assert_public_decoder_matches_prost(encoded, &prost_trace);
    prost_trace
}

fn find_field<'a>(node: &'a ProtoNode, response_name: &str) -> &'a ProtoNode {
    node.child
        .iter()
        .find(|c| matches!(&c.id, Some(ProtoNodeId::ResponseName(n)) if n == response_name))
        .unwrap_or_else(|| panic!("missing field child `{response_name}` in {node:?}"))
}

fn find_index(node: &ProtoNode, index: u32) -> &ProtoNode {
    node.child
        .iter()
        .find(|c| matches!(c.id, Some(ProtoNodeId::Index(i)) if i == index))
        .unwrap_or_else(|| panic!("missing index child `{index}` in {node:?}"))
}

fn ftv1_headers() -> FederatedTracingRequest {
    FederatedTracingRequest::Ftv1
}

fn test_subgraph() -> artemis_federation::Subgraph {
    SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

            type Query {
                user(id: ID!): User
                items(count: Int = 2): [Item!]!
                matrix: [[Item!]!]!
                nullableFail: String
                boomHolder: BoomHolder
            }

            type User {
                id: ID!
                name: String!
                profile: Profile!
            }

            type Profile {
                bio: String
            }

            type Item {
                id: Int!
                label: String!
            }

            type BoomHolder {
                ok: String!
                requiredFail: String!
                requiredNull: String!
            }

            type Product @key(fields: "upc") {
                upc: String!
                name: String!
                price: Int!
            }

            type Subscription {
                ticks: Int!
            }
            "#,
        )
        .map_schema_builder(|b| {
            b.incremental_delivery(true)
                .sync_subscription("Subscription", "ticks", |_| {
                    Ok(subscription::event_stream(subscription::iter([
                        Ok(Value::Int(1)),
                        Ok(Value::Int(2)),
                    ])))
                })
        })
        .sync_resolver("Query", "user", |ctx| {
            let id = ctx.arg_value("id").and_then(Value::as_str).unwrap_or("0");
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Ada")),
                ("profile", Value::object([("bio", Value::from("Pioneer"))])),
            ]))
        })
        .sync_resolver("Query", "items", |ctx| {
            let count = ctx.arg_value("count").and_then(Value::as_i64).unwrap_or(2);
            Ok(Value::List(
                (0..count)
                    .map(|i| {
                        Value::object([
                            ("id", Value::Int(i)),
                            ("label", Value::String(format!("item-{i}"))),
                        ])
                    })
                    .collect(),
            ))
        })
        .sync_resolver("Query", "matrix", |_| {
            Ok(Value::List(vec![Value::List(vec![
                Value::object([("id", Value::Int(10)), ("label", Value::from("m00"))]),
                Value::object([("id", Value::Int(11)), ("label", Value::from("m01"))]),
            ])]))
        })
        .sync_resolver("Query", "nullableFail", |_| {
            Err(FieldError::new("nullable exploded").with_extension("code", Value::from("BOOM")))
        })
        .sync_resolver("Query", "boomHolder", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("requiredNull", Value::Null),
            ]))
        })
        .sync_resolver("BoomHolder", "requiredFail", |_| {
            Err(FieldError::new("non-null exploded"))
        })
        .sync_entity_resolver("Product", |_ctx, rep| {
            let upc = rep.get("upc").and_then(Value::as_str).unwrap_or("");
            if upc == "bad" {
                return Err(FieldError::new("product lookup failed")
                    .with_extension("code", Value::from("NOT_FOUND")));
            }
            Ok(Value::object([
                ("upc", Value::from(upc)),
                ("name", Value::String(format!("Product {upc}"))),
                ("price", Value::Int(42)),
            ]))
        })
        .build()
        .expect("valid test subgraph")
}

#[tokio::test]
async fn nested_query_and_aliases_produce_valid_proto_trace() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    let before_secs = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap();

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ member: user(id: "1") { id fullName: name profile { bio } } }"#)
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;

    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let trace = decode_ftv1(&resp);

    // Wall-clock timestamps and monotonic duration.
    let start_ts = trace.start_time.expect("start_time");
    let end_ts = trace.end_time.expect("end_time");
    assert!(start_ts.seconds >= before_secs - 1);
    assert!(end_ts.seconds >= start_ts.seconds);
    assert!((0..1_000_000_000).contains(&start_ts.nanos));
    assert!((0..1_000_000_000).contains(&end_ts.nanos));

    let root = trace.root.expect("root node");
    assert_eq!(root.id, None);
    assert_eq!(root.error.len(), 0);

    let member = find_field(&root, "member");
    assert_eq!(member.original_field_name, "user");
    assert_eq!(member.parent_type, "Query");
    assert_eq!(member.r#type, "User");
    assert!(member.start_time <= member.end_time);
    assert!(member.end_time <= trace.duration_ns);

    let id = find_field(member, "id");
    assert_eq!(
        id.original_field_name, "",
        "unaliased field omits original_field_name"
    );
    assert_eq!(id.parent_type, "User");
    assert_eq!(id.r#type, "ID!");

    let full_name = find_field(member, "fullName");
    assert_eq!(full_name.original_field_name, "name");
    assert_eq!(full_name.parent_type, "User");
    assert_eq!(full_name.r#type, "String!");

    let profile = find_field(member, "profile");
    assert_eq!(profile.parent_type, "User");
    assert_eq!(profile.r#type, "Profile!");

    let bio = find_field(profile, "bio");
    assert_eq!(bio.parent_type, "Profile");
    assert_eq!(bio.r#type, "String");
    assert!(bio.start_time <= bio.end_time);
    assert!(bio.end_time <= trace.duration_ns);
}

#[tokio::test]
async fn lists_and_nested_lists_encode_zero_and_wide_index_nodes() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    // 25 items exercises the >16 indexed child map transition as well as index 0.
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ items(count: 25) { id label } matrix { id label } }")
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let trace = decode_ftv1(&resp);
    let root = trace.root.expect("root");

    let items = find_field(&root, "items");
    assert_eq!(items.r#type, "[Item!]!");
    assert_eq!(items.child.len(), 25);

    // Crucial proto3 oneof check: index 0 MUST be explicitly encoded and decoded as Index(0)!
    let item0 = find_index(items, 0);
    assert_eq!(item0.id, Some(ProtoNodeId::Index(0)));
    assert_eq!(item0.r#type, "");
    assert_eq!(item0.parent_type, "");
    assert_eq!(item0.start_time, 0);
    assert_eq!(item0.end_time, 0);
    assert_eq!(find_field(item0, "id").parent_type, "Item");
    assert_eq!(find_field(item0, "label").r#type, "String!");

    let item24 = find_index(items, 24);
    assert_eq!(find_field(item24, "id").r#type, "Int!");

    // Nested list `matrix: [[Item!]!]!`: matrix -> 0 -> 1 -> label
    let matrix = find_field(&root, "matrix");
    let row0 = find_index(matrix, 0);
    let cell0 = find_index(row0, 0);
    let cell1 = find_index(row0, 1);
    assert_eq!(find_field(cell0, "id").parent_type, "Item");
    assert_eq!(find_field(cell1, "label").parent_type, "Item");
}

#[tokio::test]
async fn entities_request_traces_resolved_fields_and_per_item_errors() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    let query = r"
        query($reps: [_Any!]!) {
            _entities(representations: $reps) {
                ... on Product {
                    upc
                    title: name
                    price
                }
            }
        }
    ";
    let reps = Value::List(vec![
        Value::object([
            ("__typename", Value::from("Product")),
            ("upc", Value::from("1")),
        ]),
        Value::object([
            ("__typename", Value::from("Product")),
            ("upc", Value::from("bad")),
        ]),
        Value::object([
            ("__typename", Value::from("Product")),
            ("upc", Value::from("3")),
        ]),
    ]);

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(query)
            .variable("reps", reps)
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;

    assert_eq!(resp.errors.len(), 1);
    let trace = decode_ftv1(&resp);
    let root = trace.root.expect("root");
    assert_eq!(root.error.len(), 0);

    let entities = find_field(&root, "_entities");
    assert_eq!(entities.parent_type, "Query");
    assert_eq!(entities.r#type, "[_Entity]!");

    // Entity 0 resolved cleanly.
    let e0 = find_index(entities, 0);
    assert_eq!(e0.error.len(), 0);
    assert_eq!(find_field(e0, "upc").parent_type, "Product");
    let title0 = find_field(e0, "title");
    assert_eq!(title0.original_field_name, "name");
    assert_eq!(title0.parent_type, "Product");
    assert_eq!(find_field(e0, "price").r#type, "Int!");

    // Entity 1 failed with a per-representation error at `_entities.1`.
    let e1 = find_index(entities, 1);
    assert_eq!(e1.error.len(), 1);
    assert_eq!(e1.error[0].message, "product lookup failed");
    assert_eq!(e1.error[0].location.len(), 1);
    assert!(e1.error[0].json.contains("NOT_FOUND"));

    // Entity 2 resolved cleanly.
    let e2 = find_index(entities, 2);
    assert_eq!(e2.error.len(), 0);
    assert_eq!(find_field(e2, "upc").parent_type, "Product");
}

#[tokio::test]
async fn field_errors_and_null_propagation_attach_errors_to_exact_nodes() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ nullableFail boomHolder { ok requiredFail } }")
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await;

    // `requiredFail` bubbles null up to nullable `boomHolder`.
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("nullableFail", Value::Null),
            ("boomHolder", Value::Null),
        ]))
    );
    assert_eq!(resp.errors.len(), 2);

    let trace = decode_ftv1(&resp);
    let root = trace.root.expect("root");
    assert_eq!(root.error.len(), 0);

    let nullable_fail = find_field(&root, "nullableFail");
    assert_eq!(nullable_fail.error.len(), 1);
    assert_eq!(nullable_fail.error[0].message, "nullable exploded");
    assert!(nullable_fail.error[0].json.contains("BOOM"));

    let holder = find_field(&root, "boomHolder");
    assert_eq!(holder.error.len(), 0);
    let req_fail = find_field(holder, "requiredFail");
    assert_eq!(req_fail.error.len(), 1);
    assert_eq!(req_fail.error[0].message, "non-null exploded");

    // Non-null field returning Value::Null (error raised in CompleteValue, not resolver Err).
    let resp2 = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ boomHolder { ok requiredNull } }")
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;
    assert_eq!(
        resp2.data,
        Some(Value::object([("boomHolder", Value::Null)]))
    );
    assert_eq!(resp2.errors.len(), 1);

    let null_trace = decode_ftv1(&resp2);
    let holder2 = find_field(null_trace.root.as_ref().unwrap(), "boomHolder");
    let req_null = find_field(holder2, "requiredNull");
    assert_eq!(req_null.error.len(), 1);
    assert!(req_null.error[0].message.contains("Cannot return null"));
}

#[tokio::test]
async fn request_errors_before_execution_attach_errors_to_root() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    // 1. Parse error
    let parse_err = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ ???")
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await;
    assert!(parse_err.data.is_none());
    let trace = decode_ftv1(&parse_err);
    let root = trace.root.expect("root");
    assert_eq!(root.child.len(), 0);
    assert_ne!(root.error.len(), 0);
    assert_ne!(root.error[0].location.len(), 0);

    // 2. Validation error
    let val_err = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ doesNotExist }")
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await;
    assert!(val_err.data.is_none());
    let trace = decode_ftv1(&val_err);
    let root = trace.root.expect("root");
    assert_eq!(root.child.len(), 0);
    assert_eq!(root.error.len(), 1);
    assert!(root.error[0].message.contains("doesNotExist"));

    // 3. Built-in depth limit error
    let depth_err = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { profile { bio } } }"#)
            .max_depth(Some(1))
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;
    assert!(depth_err.data.is_none());
    let trace = decode_ftv1(&depth_err);
    let root = trace.root.expect("root");
    assert_eq!(root.child.len(), 0);
    assert_eq!(root.error.len(), 1);
    assert!(root.error[0].message.contains("depth"));
}

#[tokio::test]
async fn absent_or_mismatched_header_emits_no_trace_and_marker_activates_trace() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    // Absent header -> no ftv1 extension.
    let no_hdr = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { name } }"#).instrumentation(tracer.clone()),
    )
    .await;
    assert!(no_hdr.is_ok());
    assert!(
        no_hdr
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );

    // `from_header_value` rejects unknown values and trims surrounding whitespace.
    assert_eq!(FederatedTracingRequest::from_header_value("ftv2"), None);
    assert_eq!(FederatedTracingRequest::from_header_value("FTV1"), None);
    assert_eq!(
        FederatedTracingRequest::from_header_value(" ftv1 "),
        Some(FederatedTracingRequest::Ftv1)
    );

    // Typed context value `FederatedTracingRequest::Ftv1` -> activates trace.
    let marked = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { name } }"#)
            .data(FederatedTracingRequest::Ftv1)
            .instrumentation(tracer),
    )
    .await;
    let trace = decode_ftv1(&marked);
    assert_eq!(
        find_field(trace.root.as_ref().unwrap(), "user").r#type,
        "User"
    );
}

#[tokio::test]
async fn error_masking_and_custom_transform_options() {
    let subgraph = test_subgraph();

    // Masked mode
    let masked = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().mask_errors(),
    ));
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ nullableFail }")
            .data(ftv1_headers())
            .instrumentation(masked),
    )
    .await;
    // Client response still has the real error; trace has `<masked>`.
    assert_eq!(resp.errors[0].message, "nullable exploded");
    let trace = decode_ftv1(&resp);
    let node = find_field(trace.root.as_ref().unwrap(), "nullableFail");
    assert_eq!(node.error.len(), 1);
    assert_eq!(node.error[0].message, "<masked>");
    assert!(node.error[0].json.contains("maskedBy"));

    // Custom transform that drops errors
    let drop_errs = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().transform_errors(|_| None),
    ));
    let resp2 = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ nullableFail }")
            .data(ftv1_headers())
            .instrumentation(drop_errs),
    )
    .await;
    let trace2 = decode_ftv1(&resp2);
    let node2 = find_field(trace2.root.as_ref().unwrap(), "nullableFail");
    assert_eq!(node2.error.len(), 0);
}

#[tokio::test]
async fn subscriptions_and_incremental_delivery_behaviour() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    // 1. Active subscription streams events without ftv1 extension.
    let mut stream = subscribe(
        subgraph.schema(),
        ExecutionRequest::new("subscription { ticks }")
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await
    .expect("subscribed");
    let ev1 = stream.next().await.expect("event 1");
    assert!(
        ev1.extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );
    let ev2 = stream.next().await.expect("event 2");
    assert!(
        ev2.extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );
    assert!(stream.next().await.is_none());

    // 2. Request error before subscribing still attaches error trace.
    let err_resp = subscribe(
        subgraph.schema(),
        ExecutionRequest::new("subscription { missingSub }")
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await
    .expect_err("expected validation error");
    let trace = decode_ftv1(&err_resp);
    assert_eq!(trace.root.unwrap().error.len(), 1);

    // 3. Active @defer incremental delivery omits ftv1 on streamed payloads.
    let mut inc = execute_incremental(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id ... @defer { name } } }"#)
            .data(ftv1_headers())
            .instrumentation(tracer.clone()),
    )
    .await
    .expect("incremental stream");
    while let Some(payload) = inc.next().await {
        assert!(
            payload
                .extensions
                .get(FEDERATED_TRACING_EXTENSION_KEY)
                .is_none()
        );
    }

    // 4. Non-incremental query through execute_incremental still gets ftv1!
    let mut single_inc = execute_incremental(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id } }"#)
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await
    .expect("single stream");
    let first = single_inc.next().await.expect("single response");
    let trace = decode_ftv1(&first);
    assert_eq!(
        find_field(trace.root.as_ref().unwrap(), "user").r#type,
        "User"
    );
    assert!(single_inc.next().await.is_none());
}

#[tokio::test]
async fn concurrent_requests_with_async_resolvers_do_not_bleed() {
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let fast_done = Arc::new(tokio::sync::Notify::new());
    let s_started = Arc::clone(&slow_started);
    let f_done = Arc::clone(&fast_done);
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { slow: String! fast: String! }
            "#,
        )
        .async_resolver("Query", "slow", move |_| {
            let started = Arc::clone(&s_started);
            let release = Arc::clone(&f_done);
            async move {
                started.notify_one();
                release.notified().await;
                Ok(Value::from("slow"))
            }
        })
        .sync_resolver("Query", "fast", |_| Ok(Value::from("fast")))
        .build()
        .unwrap();

    let tracer = Arc::new(FederatedTracingInstrumentation::new());
    let (r_slow, r_fast) = tokio::join!(
        execute(
            subgraph.schema(),
            ExecutionRequest::new("{ slow }")
                .data(ftv1_headers())
                .instrumentation(tracer.clone()),
        ),
        async {
            slow_started.notified().await;
            let resp = execute(
                subgraph.schema(),
                ExecutionRequest::new("{ fast }")
                    .data(ftv1_headers())
                    .instrumentation(tracer.clone()),
            )
            .await;
            fast_done.notify_one();
            resp
        },
    );

    let t_slow = decode_ftv1(&r_slow);
    let t_fast = decode_ftv1(&r_fast);

    let root_slow = t_slow.root.unwrap();
    let root_fast = t_fast.root.unwrap();
    assert_eq!(root_slow.child.len(), 1);
    assert_eq!(find_field(&root_slow, "slow").r#type, "String!");
    assert!(
        t_slow.duration_ns >= t_fast.duration_ns,
        "slow trace ({}ns) should span fast trace ({}ns)",
        t_slow.duration_ns,
        t_fast.duration_ns
    );

    assert_eq!(root_fast.child.len(), 1);
    assert_eq!(find_field(&root_fast, "fast").r#type, "String!");
}

// ---------------------------------------------------------------------------
// Implicit-state regressions (spec/README.md, spec/TraceLifecycle.tla).
// ---------------------------------------------------------------------------

/// Answers `wrap_subscribe` itself, without calling the inner layers, with a
/// source stream that yields one event and then fails.
struct ShortCircuitSubscribe;

impl artemis_core::Instrumentation for ShortCircuitSubscribe {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::SUBSCRIBE
    }

    fn wrap_subscribe<'a>(
        &'a self,
        _ctx: artemis_core::SubscribeContext<'a>,
        _next: artemis_core::NextSubscribe<'a>,
    ) -> artemis_core::BoxFuture<'a, Result<artemis_core::EventStream, ExecutionResponse>> {
        Box::pin(async move {
            Ok(subscription::event_stream(subscription::iter([
                Ok(Value::Int(7)),
                Err(FieldError::new("source broke")),
            ])))
        })
    }
}

// T-1 (EmitOnlyOnSingleResponses, NoEventRecording): ftv1 learned that a
// subscription stream started only from its own `wrap_subscribe`. When an
// instrumentation registered before it answered `wrap_subscribe`, every
// event's fields were recorded into the request's tree and a source error
// after the first event got an `ftv1` trace of those events.
#[tokio::test]
async fn subscription_answered_by_an_outer_instrumentation_gets_no_trace() {
    let subgraph = test_subgraph();
    let mut stream = subscribe(
        subgraph.schema(),
        ExecutionRequest::new("subscription { ticks }")
            .data(ftv1_headers())
            .instrumentation(Arc::new(ShortCircuitSubscribe))
            .instrumentation(Arc::new(FederatedTracingInstrumentation::new())),
    )
    .await
    .expect("subscribed");
    let event = stream.next().await.expect("event");
    assert_eq!(event.data, Some(Value::object([("ticks", Value::Int(7))])));
    assert!(
        !event
            .extensions
            .contains_key(FEDERATED_TRACING_EXTENSION_KEY)
    );
    let failed = stream.next().await.expect("source error response");
    assert_eq!(failed.errors[0].message, "source broke");
    assert!(
        !failed
            .extensions
            .contains_key(FEDERATED_TRACING_EXTENSION_KEY),
        "a subscription event response must not carry an inline trace"
    );
    assert!(stream.next().await.is_none());
}

// T-2: with `transform_errors`, the error was hung on the node of its
// original path while its `json` carried the transformed path.
#[tokio::test]
async fn transformed_error_is_placed_at_its_transformed_path() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().transform_errors(|err| {
            let mut moved = err.clone();
            moved.path = vec![artemis_core::PathSegment::Field("user".into())];
            Some(moved)
        }),
    ));
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ nullableFail user(id: "1") { id } }"#)
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;
    let trace = decode_ftv1(&resp);
    let root = trace.root.as_ref().unwrap();
    let user = find_field(root, "user");
    assert_eq!(user.error.len(), 1, "error belongs on `user`");
    assert!(
        user.error[0].json.contains(r#""path":["user"]"#),
        "{}",
        user.error[0].json
    );
    assert_eq!(find_field(root, "nullableFail").error.len(), 0);
}

fn chain(depth: usize, child_first: bool) -> String {
    let mut q = String::from("a");
    for _ in 0..depth {
        q = if child_first {
            format!("child {{ {q} }} a")
        } else {
            format!("a child {{ {q} }}")
        };
    }
    format!("{{ {q} }}")
}

fn chain_depth(node: &ProtoNode) -> usize {
    let mut names: Vec<&str> = node
        .child
        .iter()
        .map(|c| match &c.id {
            Some(ProtoNodeId::ResponseName(n)) => n.as_str(),
            other => panic!("unexpected node id {other:?}"),
        })
        .collect();
    names.sort_unstable();
    if names == ["a"] {
        return 0;
    }
    assert_eq!(names, ["a", "child"]);
    1 + chain_depth(find_field(node, "child"))
}

// The encoder keeps 64 pending siblings in an inline array and the rest in an
// overflow Vec (spec/TraceEncoder.tla). Depth 98 (deep enough for the overflow,
// shallow enough for prost's default decode recursion limit of 100).
#[tokio::test]
async fn traces_deeper_than_the_inline_encoder_stack_round_trip() {
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { a: String child: Node }
            type Node { a: String child: Node }
            "#,
        )
        .sync_resolver("Query", "child", |_| {
            Ok(Value::object([("a", Value::from("x"))]))
        })
        .sync_resolver("Node", "child", |_| {
            Ok(Value::object([("a", Value::from("x"))]))
        })
        .build()
        .unwrap();
    for depth in [63, 64, 65, 98] {
        for child_first in [true, false] {
            let mut request = ExecutionRequest::new(chain(depth, child_first))
                .data(ftv1_headers())
                .instrumentation(Arc::new(FederatedTracingInstrumentation::new()));
            request.max_depth = None;
            let resp = execute(subgraph.schema(), request).await;
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);
            let trace = decode_ftv1(&resp);
            assert_eq!(chain_depth(trace.root.as_ref().unwrap()), depth);
        }
    }
}

#[tokio::test]
async fn public_decoder_round_trips_queries_lists_aliases_errors_and_entities() {
    let subgraph = test_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::new());

    // 1. Queries, aliases, list indices (including index 0), and field errors.
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            r#"{ member: user(id: "7") { fullName: name profile { bio } } items(count: 3) { id label } nullableFail }"#,
        )
        .data(ftv1_headers())
        .instrumentation(tracer.clone()),
    )
    .await;
    let raw = resp
        .extensions
        .get(FEDERATED_TRACING_EXTENSION_KEY)
        .and_then(Value::as_str)
        .expect("extensions.ftv1");
    let trace = decode_ftv1_public(raw).expect("decode_ftv1");

    let start_ts = trace.start_time.expect("start_time");
    let end_ts = trace.end_time.expect("end_time");
    assert!(start_ts.to_system_time().is_some());
    assert!(end_ts.to_system_time().is_some());
    assert!(end_ts.seconds >= start_ts.seconds);

    let root = trace.root.as_ref().expect("root node");
    assert_eq!(root.id, None);
    assert_eq!(root.response_name(), None);
    assert_eq!(root.index(), None);

    let full_name = trace
        .find_path(&[
            PathSegment::Field("member".to_owned()),
            PathSegment::Field("fullName".to_owned()),
        ])
        .expect("member.fullName");
    assert_eq!(full_name.response_name(), Some("fullName"));
    assert_eq!(full_name.original_field_name, "name");
    assert_eq!(full_name.parent_type, "User");
    assert_eq!(full_name.field_type, "String!");
    assert!(full_name.duration_ns() <= trace.duration_ns);

    let item0_label = trace
        .find_path(&[
            PathSegment::Field("items".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("label".to_owned()),
        ])
        .expect("items.0.label");
    assert_eq!(item0_label.parent_type, "Item");
    assert_eq!(item0_label.field_type, "String!");
    let item0 = root
        .child_field("items")
        .and_then(|n| n.child_index(0))
        .expect("items.0");
    assert_eq!(item0.index(), Some(0));

    let failed = root.child_field("nullableFail").expect("nullableFail");
    assert_eq!(failed.errors.len(), 1);
    assert_eq!(failed.errors[0].message, "nullable exploded");
    assert_eq!(failed.errors[0].locations.len(), 1);
    assert!(failed.errors[0].json.contains("BOOM"));

    // 2. `_entities` with alias and per-item error.
    let reps = Value::List(vec![
        Value::object([
            ("__typename", Value::from("Product")),
            ("upc", Value::from("1")),
        ]),
        Value::object([
            ("__typename", Value::from("Product")),
            ("upc", Value::from("bad")),
        ]),
    ]);
    let ent_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { upc title: name } } }",
        )
        .variable("reps", reps)
        .data(ftv1_headers())
        .instrumentation(tracer),
    )
    .await;
    let ent_raw = ent_resp
        .extensions
        .get(FEDERATED_TRACING_EXTENSION_KEY)
        .and_then(Value::as_str)
        .expect("entities extensions.ftv1");
    let ent_trace = decode_ftv1_public(ent_raw).expect("decode entities ftv1");
    let title0 = ent_trace
        .find_path(&[
            PathSegment::Field("_entities".to_owned()),
            PathSegment::Index(0),
            PathSegment::Field("title".to_owned()),
        ])
        .expect("_entities.0.title");
    assert_eq!(title0.original_field_name, "name");
    assert_eq!(title0.parent_type, "Product");
    let err1 = ent_trace
        .find_path(&[
            PathSegment::Field("_entities".to_owned()),
            PathSegment::Index(1),
        ])
        .expect("_entities.1");
    assert_eq!(err1.errors.len(), 1);
    assert_eq!(err1.errors[0].message, "product lookup failed");
}

// ---------------------------------------------------------------------------
// Selective tracing (`include_trivial_fields` & `should_trace_field`)
// ---------------------------------------------------------------------------

const SELECTIVE_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

    type Query {
        user(id: ID!): SelUser
        boomHolder: SelBoomHolder
        coercionHolder: SelCoercionHolder
        holder: SelHolder
        wrapped: SelWrapped
        nullableFail: String
    }

    type SelUser {
        id: ID!
        name: String!
        bio: String!
        profile: SelProfile!
        items: [SelItem!]!
    }

    type SelProfile {
        tagline: String!
        computedScore: Int!
    }

    type SelItem {
        id: Int!
        label: String!
        enriched: String!
    }

    type SelBoomHolder {
        ok: String!
        requiredNull: String!
    }

    type SelCoercionHolder {
        ok: String!
        badInt: Int!
    }

    type SelHolder {
        nested: SelNested
    }

    type SelNested {
        ok: String!
        badNull: String!
    }

    type SelWrapped {
        ok: String!
        failWrapped: String
    }

    type SelProduct @key(fields: "upc") {
        upc: String!
        name: String!
    }
"#;

fn selective_subgraph() -> artemis_federation::Subgraph {
    SubgraphBuilder::new()
        .add_sdl(SELECTIVE_SDL)
        .sync_resolver("Query", "user", |ctx| {
            let id = ctx.arg_value("id").and_then(Value::as_str).unwrap_or("0");
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Ada")),
                (
                    "profile",
                    Value::object([("tagline", Value::from("Coder"))]),
                ),
                (
                    "items",
                    Value::List(vec![
                        Value::object([("id", Value::Int(1)), ("label", Value::from("first"))]),
                        Value::object([("id", Value::Int(2)), ("label", Value::from("second"))]),
                    ]),
                ),
            ]))
        })
        .sync_resolver("SelUser", "bio", |_| Ok(Value::from("Custom bio")))
        .sync_resolver("SelProfile", "computedScore", |_| Ok(Value::Int(99)))
        .sync_resolver("SelItem", "enriched", |ctx| {
            let label = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("label"))
                .and_then(Value::as_str)
                .unwrap_or("?");
            Ok(Value::String(format!("enriched:{label}")))
        })
        .sync_resolver("Query", "boomHolder", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("requiredNull", Value::Null),
            ]))
        })
        .sync_resolver("Query", "coercionHolder", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("badInt", Value::from("not-an-int")),
            ]))
        })
        .sync_resolver("Query", "holder", |_| {
            Ok(Value::object([(
                "nested",
                Value::object([("ok", Value::from("fine")), ("badNull", Value::Null)]),
            )]))
        })
        .sync_resolver("Query", "wrapped", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("failWrapped", Value::from("ignored")),
            ]))
        })
        .sync_resolver("Query", "nullableFail", |_| {
            Err(FieldError::new("nullable exploded"))
        })
        .sync_entity_resolver("SelProduct", |_ctx, rep| {
            let upc = rep.get("upc").and_then(Value::as_str).unwrap_or("");
            if upc == "bad" {
                return Err(FieldError::new("entity lookup failed"));
            }
            Ok(Value::object([
                ("upc", Value::from(upc)),
                ("name", Value::String(format!("Product {upc}"))),
            ]))
        })
        .build()
        .expect("valid selective subgraph")
}

fn find_field_opt<'a>(node: &'a ProtoNode, response_name: &str) -> Option<&'a ProtoNode> {
    node.child
        .iter()
        .find(|c| matches!(&c.id, Some(ProtoNodeId::ResponseName(n)) if n == response_name))
}

#[test]
fn options_default_and_debug_include_selective_fields() {
    let default_dbg = format!("{:?}", FederatedTracingOptions::default());
    assert!(
        default_dbg.contains("include_trivial_fields: true"),
        "{default_dbg}"
    );
    assert!(
        default_dbg.contains("custom_should_trace: false"),
        "{default_dbg}"
    );
    assert!(
        default_dbg.contains("custom_should_trace_field: false"),
        "{default_dbg}"
    );

    let custom_dbg = format!(
        "{:?}",
        FederatedTracingOptions::new()
            .include_trivial_fields(false)
            .should_trace_field(|_| true)
    );
    assert!(
        custom_dbg.contains("include_trivial_fields: false"),
        "{custom_dbg}"
    );
    assert!(
        custom_dbg.contains("custom_should_trace_field: true"),
        "{custom_dbg}"
    );
}

#[tokio::test]
async fn include_trivial_fields_false_omits_trivial_leaves_and_reconstructs_nested_custom_paths() {
    let subgraph = selective_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().include_trivial_fields(false),
    ));

    // 1. Mix of custom resolvers and trivial leaves, including nested custom resolvers
    // beneath skipped trivial object (`profile`) and list (`items` -> `0`/`1`) parents.
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            r#"{
                member: user(id: "1") {
                    __typename
                    id
                    fullName: name
                    bio
                    profile {
                        tagline
                        score: computedScore
                    }
                    items {
                        id
                        label
                        enriched
                    }
                }
            }"#,
        )
        .data(ftv1_headers())
        .instrumentation(tracer.clone()),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let trace = decode_ftv1(&resp);
    let root = trace.root.expect("root");
    assert_eq!(root.child.len(), 1);

    let member = find_field(&root, "member");
    assert_eq!(member.original_field_name, "user");
    assert_eq!(member.parent_type, "Query");
    assert_eq!(member.r#type, "SelUser");
    assert!(member.start_time <= member.end_time);
    assert!(member.end_time <= trace.duration_ns);

    // Trivial leaves & introspection on `SelUser` are omitted.
    assert!(find_field_opt(member, "__typename").is_none());
    assert!(find_field_opt(member, "id").is_none());
    assert!(find_field_opt(member, "fullName").is_none());

    // Direct custom field on `SelUser`.
    let bio = find_field(member, "bio");
    assert_eq!(bio.parent_type, "SelUser");
    assert_eq!(bio.r#type, "String!");
    assert!(bio.start_time <= bio.end_time);
    assert!(bio.end_time <= trace.duration_ns);

    // Lazily created trivial parent object `profile` has bare container metadata.
    let profile = find_field(member, "profile");
    assert_eq!(profile.parent_type, "");
    assert_eq!(profile.r#type, "");
    assert_eq!(profile.original_field_name, "");
    assert_eq!(profile.start_time, 0);
    assert_eq!(profile.end_time, 0);
    assert!(find_field_opt(profile, "tagline").is_none());

    let score = find_field(profile, "score");
    assert_eq!(score.original_field_name, "computedScore");
    assert_eq!(score.parent_type, "SelProfile");
    assert_eq!(score.r#type, "Int!");
    assert!(score.start_time <= score.end_time);
    assert!(score.end_time <= trace.duration_ns);

    // Lazily created trivial list `items` and index containers `0`, `1`.
    let items = find_field(member, "items");
    assert_eq!(items.parent_type, "");
    assert_eq!(items.r#type, "");
    assert_eq!(items.start_time, 0);
    assert_eq!(items.end_time, 0);
    assert_eq!(items.child.len(), 2);

    for idx in 0..2 {
        let item = find_index(items, idx);
        assert_eq!(item.id, Some(ProtoNodeId::Index(idx)));
        assert_eq!(item.parent_type, "");
        assert_eq!(item.r#type, "");
        assert_eq!(item.start_time, 0);
        assert_eq!(item.end_time, 0);
        assert!(find_field_opt(item, "id").is_none());
        assert!(find_field_opt(item, "label").is_none());
        assert_eq!(item.child.len(), 1);
        let enriched = find_field(item, "enriched");
        assert_eq!(enriched.parent_type, "SelItem");
        assert_eq!(enriched.r#type, "String!");
        assert!(enriched.start_time <= enriched.end_time);
        assert!(enriched.end_time <= trace.duration_ns);
    }

    // 2. When a custom parent only has trivial descendants, no container nodes are created.
    let trivial_only = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id profile { tagline } items { id label } } }"#)
            .data(ftv1_headers())
            .instrumentation(tracer),
    )
    .await;
    assert!(trivial_only.errors.is_empty(), "{:?}", trivial_only.errors);
    let trivial_trace = decode_ftv1(&trivial_only);
    let user = find_field(trivial_trace.root.as_ref().unwrap(), "user");
    assert!(
        user.child.is_empty(),
        "expected no child nodes for trivial descendants, got {:?}",
        user.child
    );
}

#[tokio::test]
async fn include_trivial_fields_false_records_errors_on_trivial_and_coerced_fields() {
    let subgraph = selective_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().include_trivial_fields(false),
    ));

    // Trivial non-null error (`requiredNull`) + trivial scalar coercion error (`badInt`)
    // + trivial error beneath a skipped trivial parent (`holder.nested.badNull`).
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            "{ boomHolder { ok requiredNull } coercionHolder { ok badInt } holder { nested { ok badNull } } }",
        )
        .data(ftv1_headers())
        .instrumentation(tracer),
    )
    .await;
    assert_eq!(resp.errors.len(), 3, "{:?}", resp.errors);

    let trace = decode_ftv1(&resp);
    let root = trace.root.expect("root");

    let boom = find_field(&root, "boomHolder");
    assert!(find_field_opt(boom, "ok").is_none());
    let req_null = find_field(boom, "requiredNull");
    assert_eq!(req_null.error.len(), 1);
    assert!(req_null.error[0].message.contains("Cannot return null"));

    let coercion = find_field(&root, "coercionHolder");
    assert!(find_field_opt(coercion, "ok").is_none());
    let bad_int = find_field(coercion, "badInt");
    assert_eq!(bad_int.error.len(), 1);

    let holder = find_field(&root, "holder");
    let nested = find_field(holder, "nested");
    assert!(find_field_opt(nested, "ok").is_none());
    let bad_null = find_field(nested, "badNull");
    assert_eq!(bad_null.error.len(), 1);
    assert!(bad_null.error[0].message.contains("Cannot return null"));
}

#[tokio::test]
async fn include_trivial_fields_false_records_errors_on_wrapped_and_entity_fields() {
    struct FailTrivialWrapper;

    impl artemis_core::FieldWrapper for FailTrivialWrapper {
        fn wraps_field(
            &self,
            _parent_type: &artemis_core::ObjectType,
            field_def: &artemis_core::FieldDef,
            _has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            field_def.name == "failWrapped"
        }

        fn wrap_field<'a>(
            &'a self,
            _ctx: artemis_core::FieldWrapContext<'a>,
            _next: artemis_core::NextField<'a>,
        ) -> artemis_core::ResolveFuture<'a> {
            artemis_core::ResolveFuture::Ready(Err(FieldError::new("wrapped trivial failed")))
        }
    }

    struct FailTrivialInst;

    impl artemis_core::Instrumentation for FailTrivialInst {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::FIELD
        }

        fn field_wrapper(&self) -> Option<&dyn artemis_core::FieldWrapper> {
            Some(&FailTrivialWrapper)
        }

        fn has_field_callbacks(&self) -> bool {
            false
        }
    }

    let subgraph = selective_subgraph();
    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().include_trivial_fields(false),
    ));

    // 1. Trivial field failing via `FieldWrapper` still records error at exact path.
    let wrapped_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ wrapped { ok failWrapped } }")
            .data(ftv1_headers())
            .instrumentation(tracer.clone())
            .instrumentation(Arc::new(FailTrivialInst)),
    )
    .await;
    assert_eq!(wrapped_resp.errors.len(), 1);
    let wrapped_trace = decode_ftv1(&wrapped_resp);
    let wrapped = find_field(wrapped_trace.root.as_ref().unwrap(), "wrapped");
    assert!(find_field_opt(wrapped, "ok").is_none());
    let fail_wrapped = find_field(wrapped, "failWrapped");
    assert_eq!(fail_wrapped.error.len(), 1);
    assert_eq!(fail_wrapped.error[0].message, "wrapped trivial failed");

    // 2. `_entities` with mixed success (only trivial fields) and failure: only failed
    // index node `1` is created; indices `0` and `2` are omitted.
    let reps = Value::List(vec![
        Value::object([
            ("__typename", Value::from("SelProduct")),
            ("upc", Value::from("1")),
        ]),
        Value::object([
            ("__typename", Value::from("SelProduct")),
            ("upc", Value::from("bad")),
        ]),
        Value::object([
            ("__typename", Value::from("SelProduct")),
            ("upc", Value::from("3")),
        ]),
    ]);
    let ent_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(
            "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on SelProduct { upc name } } }",
        )
        .variable("reps", reps)
        .data(ftv1_headers())
        .instrumentation(tracer),
    )
    .await;
    assert_eq!(ent_resp.errors.len(), 1);
    let ent_trace = decode_ftv1(&ent_resp);
    let entities = find_field(ent_trace.root.as_ref().unwrap(), "_entities");
    assert_eq!(entities.child.len(), 1);
    let e1 = find_index(entities, 1);
    assert_eq!(e1.error.len(), 1);
    assert_eq!(e1.error[0].message, "entity lookup failed");
}

#[tokio::test]
async fn should_trace_field_records_or_drops_errors_on_filtered_fields() {
    let subgraph = selective_subgraph();

    // 1. Custom resolver failing while skipped by `should_trace_field`: error still recorded.
    let skip_all_tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().should_trace_field(|_| false),
    ));
    let fail_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ nullableFail }")
            .data(ftv1_headers())
            .instrumentation(skip_all_tracer),
    )
    .await;
    assert_eq!(fail_resp.errors.len(), 1);
    let fail_trace = decode_ftv1(&fail_resp);
    let failed_node = find_field(fail_trace.root.as_ref().unwrap(), "nullableFail");
    assert_eq!(failed_node.error.len(), 1);
    assert_eq!(failed_node.error[0].message, "nullable exploded");

    // 2. Same query when `transform_errors` drops the error produces no phantom child node.
    let drop_tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new()
            .should_trace_field(|_| false)
            .transform_errors(|_| None),
    ));
    let dropped_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new("{ nullableFail }")
            .data(ftv1_headers())
            .instrumentation(drop_tracer),
    )
    .await;
    let dropped_trace = decode_ftv1(&dropped_resp);
    assert!(
        dropped_trace.root.unwrap().child.is_empty(),
        "dropped error on skipped field must not create a phantom node"
    );
}

#[tokio::test]
async fn should_trace_field_predicate_runs_once_per_field_and_composes_with_include_trivial_fields()
{
    let subgraph = selective_subgraph();

    // 1. Predicate selecting only fields on `SelUser` (with default `include_trivial_fields = true`).
    let user_only = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().should_trace_field(|ctx| ctx.parent_type.name == "SelUser"),
    ));
    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id name profile { tagline } } }"#)
            .data(ftv1_headers())
            .instrumentation(user_only),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let trace = decode_ftv1(&resp);
    let user = find_field(trace.root.as_ref().unwrap(), "user");
    // `Query.user` was filtered out by predicate and created lazily as container for `SelUser` fields.
    assert_eq!(user.parent_type, "");
    assert_eq!(user.start_time, 0);
    assert_eq!(user.end_time, 0);
    assert_eq!(find_field(user, "id").parent_type, "SelUser");
    assert_eq!(find_field(user, "name").parent_type, "SelUser");
    let profile = find_field(user, "profile");
    assert_eq!(profile.parent_type, "SelUser");
    assert_eq!(profile.child, Vec::new());

    // 2. Predicate runs once per field (in `on_field_start`, never re-invoked in `on_field_end`).
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let alternating = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().should_trace_field(move |_| {
            calls_cb.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
        }),
    ));
    let alt_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id name bio } }"#)
            .data(ftv1_headers())
            .instrumentation(alternating),
    )
    .await;
    assert!(alt_resp.errors.is_empty(), "{:?}", alt_resp.errors);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        4,
        "predicate must run exactly once per executed field"
    );
    let alt_trace = decode_ftv1(&alt_resp);
    let alt_root = alt_trace.root.expect("root");
    let alt_user = find_field(&alt_root, "user");
    assert_eq!(alt_user.parent_type, "Query");
    assert!(alt_user.start_time <= alt_user.end_time);
    assert!(alt_user.end_time <= alt_trace.duration_ns);
    // Call 0 (`user`) -> true; Call 1 (`id`) -> false; Call 2 (`name`) -> true; Call 3 (`bio`) -> false.
    assert!(find_field_opt(alt_user, "id").is_none());
    assert_eq!(find_field(alt_user, "name").parent_type, "SelUser");
    assert!(find_field_opt(alt_user, "bio").is_none());

    // 3. Combined `.include_trivial_fields(false).should_trace_field(...)` skips trivial fields
    // before invoking the predicate.
    let saw_trivial = Arc::new(AtomicBool::new(false));
    let saw_trivial_cb = Arc::clone(&saw_trivial);
    let custom_calls = Arc::new(AtomicUsize::new(0));
    let custom_calls_cb = Arc::clone(&custom_calls);
    let combined = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new()
            .include_trivial_fields(false)
            .should_trace_field(move |ctx| {
                if !ctx.has_custom_resolver {
                    saw_trivial_cb.store(true, Ordering::Relaxed);
                }
                custom_calls_cb.fetch_add(1, Ordering::Relaxed);
                ctx.field_def.name != "bio"
            }),
    ));
    let comb_resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id name bio profile { computedScore } } }"#)
            .data(ftv1_headers())
            .instrumentation(combined),
    )
    .await;
    assert!(comb_resp.errors.is_empty(), "{:?}", comb_resp.errors);
    assert!(
        !saw_trivial.load(Ordering::Relaxed),
        "predicate must not be invoked on trivial fields when include_trivial_fields(false)"
    );
    // Custom resolvers: `Query.user`, `SelUser.bio`, `SelProfile.computedScore` = 3 calls.
    assert_eq!(custom_calls.load(Ordering::Relaxed), 3);
    let comb_trace = decode_ftv1(&comb_resp);
    let comb_user = find_field(comb_trace.root.as_ref().unwrap(), "user");
    assert!(find_field_opt(comb_user, "bio").is_none());
    assert!(find_field_opt(comb_user, "id").is_none());
    let comb_profile = find_field(comb_user, "profile");
    assert_eq!(
        find_field(comb_profile, "computedScore").parent_type,
        "SelProfile"
    );
}

#[tokio::test]
async fn selective_tracing_zero_overhead_when_header_absent() {
    let subgraph = selective_subgraph();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new()
            .include_trivial_fields(false)
            .should_trace_field(move |_| {
                calls_cb.fetch_add(1, Ordering::Relaxed);
                true
            }),
    ));

    let resp = execute(
        subgraph.schema(),
        ExecutionRequest::new(r#"{ user(id: "1") { id name bio profile { computedScore } } }"#)
            .instrumentation(tracer),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert!(
        resp.extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn selective_tracing_subscription_short_circuit_still_emits_no_trace() {
    let subgraph = test_subgraph();
    for options in [
        FederatedTracingOptions::new().include_trivial_fields(false),
        FederatedTracingOptions::new().should_trace_field(|_| false),
    ] {
        let mut stream = subscribe(
            subgraph.schema(),
            ExecutionRequest::new("subscription { ticks }")
                .data(ftv1_headers())
                .instrumentation(Arc::new(ShortCircuitSubscribe))
                .instrumentation(Arc::new(FederatedTracingInstrumentation::with_options(
                    options,
                ))),
        )
        .await
        .expect("subscribed");

        let event = stream.next().await.expect("event");
        assert_eq!(event.data, Some(Value::object([("ticks", Value::Int(7))])));
        assert!(
            !event
                .extensions
                .contains_key(FEDERATED_TRACING_EXTENSION_KEY)
        );
        let failed = stream.next().await.expect("source error response");
        assert_eq!(failed.errors[0].message, "source broke");
        assert!(
            !failed
                .extensions
                .contains_key(FEDERATED_TRACING_EXTENSION_KEY)
        );
        assert!(stream.next().await.is_none());
    }
}

#[tokio::test]
async fn selective_tracing_concurrent_async_resolvers_with_trivial_siblings() {
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let fast_done = Arc::new(tokio::sync::Notify::new());
    let s_started = Arc::clone(&slow_started);
    let f_done = Arc::clone(&fast_done);
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { slow: Box! fast: Box! }
            type Box { id: ID! label: String! detail: String! }
            "#,
        )
        .async_resolver("Query", "slow", move |_| {
            let started = Arc::clone(&s_started);
            let release = Arc::clone(&f_done);
            async move {
                started.notify_one();
                release.notified().await;
                Ok(Value::object([
                    ("id", Value::from("s1")),
                    ("label", Value::from("Slow")),
                ]))
            }
        })
        .async_resolver("Query", "fast", |_| async {
            Ok(Value::object([
                ("id", Value::from("f1")),
                ("label", Value::from("Fast")),
            ]))
        })
        .async_resolver("Box", "detail", |ctx| {
            let label = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("label"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            async move { Ok(Value::String(format!("detail:{label}"))) }
        })
        .build()
        .unwrap();

    let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
        FederatedTracingOptions::new().include_trivial_fields(false),
    ));
    let (r_slow, r_fast) = tokio::join!(
        execute(
            subgraph.schema(),
            ExecutionRequest::new("{ slow { id label detail } }")
                .data(ftv1_headers())
                .instrumentation(tracer.clone()),
        ),
        async {
            slow_started.notified().await;
            let resp = execute(
                subgraph.schema(),
                ExecutionRequest::new("{ fast { id label detail } }")
                    .data(ftv1_headers())
                    .instrumentation(tracer.clone()),
            )
            .await;
            fast_done.notify_one();
            resp
        },
    );

    let t_slow = decode_ftv1(&r_slow);
    let slow_box = find_field(t_slow.root.as_ref().unwrap(), "slow");
    assert!(find_field_opt(slow_box, "id").is_none());
    assert!(find_field_opt(slow_box, "label").is_none());
    let slow_detail = find_field(slow_box, "detail");
    assert_eq!(slow_detail.parent_type, "Box");
    assert!(slow_detail.start_time <= slow_detail.end_time);
    assert!(slow_detail.end_time <= t_slow.duration_ns);

    let t_fast = decode_ftv1(&r_fast);
    assert!(
        t_slow.duration_ns >= t_fast.duration_ns,
        "slow trace ({}ns) should span fast trace ({}ns)",
        t_slow.duration_ns,
        t_fast.duration_ns
    );
    let fast_box = find_field(t_fast.root.as_ref().unwrap(), "fast");
    assert!(find_field_opt(fast_box, "id").is_none());
    assert!(find_field_opt(fast_box, "label").is_none());
    let fast_detail = find_field(fast_box, "detail");
    assert_eq!(fast_detail.parent_type, "Box");
    assert!(fast_detail.start_time <= fast_detail.end_time);
    assert!(fast_detail.end_time <= t_fast.duration_ns);
}

#[tokio::test]
async fn should_trace_field_state_routes_correctly_alongside_other_stateful_field_instrumentations()
{
    // Another field-observing instrumentation that always returns its own
    // per-field state forces the executor onto its multi-state (`Many`)
    // routing path; each layer must get back exactly the state it returned.
    struct Stateful {
        mismatches: Arc<AtomicUsize>,
        ends: Arc<AtomicUsize>,
    }

    impl artemis_core::Instrumentation for Stateful {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::FIELD
        }

        fn on_field_start(
            &self,
            ctx: &artemis_core::FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            Some(Box::new(ctx.path.len()))
        }

        fn on_field_end(
            &self,
            ctx: &artemis_core::FieldInstrumentationContext<'_>,
            state: Option<Box<dyn std::any::Any + Send>>,
            _result: Result<&Value, &artemis_core::GraphQLError>,
        ) {
            self.ends.fetch_add(1, Ordering::Relaxed);
            let ok = state
                .and_then(|s| s.downcast::<usize>().ok())
                .is_some_and(|depth| *depth == ctx.path.len());
            if !ok {
                self.mismatches.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let subgraph = selective_subgraph();
    let query = r#"{ user(id: "1") { id name bio profile { tagline computedScore } } }"#;

    for tracer_first in [true, false] {
        let mismatches = Arc::new(AtomicUsize::new(0));
        let ends = Arc::new(AtomicUsize::new(0));
        let stateful = Arc::new(Stateful {
            mismatches: Arc::clone(&mismatches),
            ends: Arc::clone(&ends),
        });
        let tracer = Arc::new(FederatedTracingInstrumentation::with_options(
            FederatedTracingOptions::new()
                .should_trace_field(|ctx| ctx.parent_type.name != "SelProfile"),
        ));
        let req = ExecutionRequest::new(query).data(ftv1_headers());
        let req = if tracer_first {
            req.instrumentation(tracer).instrumentation(stateful)
        } else {
            req.instrumentation(stateful).instrumentation(tracer)
        };
        let resp = execute(subgraph.schema(), req).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            mismatches.load(Ordering::Relaxed),
            0,
            "tracer_first={tracer_first}"
        );
        assert_eq!(
            ends.load(Ordering::Relaxed),
            7,
            "tracer_first={tracer_first}"
        );

        let trace = decode_ftv1(&resp);
        let user = find_field(trace.root.as_ref().unwrap(), "user");
        assert_eq!(user.parent_type, "Query");
        assert!(user.start_time <= user.end_time);
        for name in ["id", "name", "bio"] {
            let node = find_field(user, name);
            assert_eq!(node.parent_type, "SelUser", "{name}");
            assert!(node.start_time <= node.end_time, "{name}");
            assert!(node.end_time <= trace.duration_ns, "{name}");
        }
        let profile = find_field(user, "profile");
        assert_eq!(profile.parent_type, "SelUser");
        assert!(profile.start_time <= profile.end_time);
        assert!(
            profile.child.is_empty(),
            "SelProfile fields are filtered: {:?}",
            profile.child
        );
    }
}

struct PassThroughFieldWrapper;

impl artemis_core::FieldWrapper for PassThroughFieldWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: artemis_core::FieldWrapContext<'a>,
        next: artemis_core::NextField<'a>,
    ) -> artemis_core::ResolveFuture<'a> {
        next.resolve(ctx)
    }
}

impl artemis_core::Instrumentation for PassThroughFieldWrapper {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn artemis_core::FieldWrapper> {
        Some(self)
    }
}

/// How long `fast` sleeps before resolving.
const B8_FAST_SLEEP: std::time::Duration = std::time::Duration::from_millis(5);
/// Margin `slow` adds on top of the wall time already elapsed at release.
const B8_SLOW_MARGIN: std::time::Duration = std::time::Duration::from_millis(45);

/// How long `slow` sleeps once released after `fast` finished.
///
/// ftv1 times fields with the real clock, so paused tokio time cannot drive
/// it. Sleeping for everything elapsed since `t0` (taken before `execute`)
/// plus [`B8_SLOW_MARGIN`] makes `slow >= fast + B8_SLOW_MARGIN` hold however
/// slowly CI runs: with the fix, `fast`'s end is recorded before `slow` is
/// released, so `fast <= t0.elapsed()` at release, while `slow` starts before
/// release and ends after this sleep. Without the fix `fast`'s end waits for
/// `slow` and `fast` reports about `slow`'s duration.
fn b8_slow_hold(t0: std::time::Instant) -> std::time::Duration {
    t0.elapsed() + B8_SLOW_MARGIN
}

fn b8_nanos(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_nanos()).expect("fits in u64")
}

/// Task B8: with a `FieldWrapper` installed alongside
/// `FederatedTracingInstrumentation`, concurrent async sibling fields on an
/// object (`execute_compiled_fields_wrapped`) record their own
/// `end_time - start_time` in the decoded `ftv1` protobuf `Trace` rather than
/// `fast` absorbing `slow`'s batch duration, in both selection orders and both
/// registration orders.
#[tokio::test]
async fn ftv1_with_field_wrapper_records_individual_async_sibling_durations() {
    use artemis_core::{Instrumentation, SchemaBuilder};
    use tokio::sync::Notify;

    for (query, expected_keys) in [
        ("{ fast slow }", ["fast", "slow"]),
        ("{ slow fast }", ["slow", "fast"]),
    ] {
        for ftv1_first in [true, false] {
            let t0 = std::time::Instant::now();
            let fast_done = Arc::new(Notify::new());
            let fast_done_f = Arc::clone(&fast_done);
            let fast_done_s = Arc::clone(&fast_done);

            let schema = SchemaBuilder::new()
                .add_sdl("type Query { fast: String! slow: String! }")
                .async_resolver("Query", "fast", move |_| {
                    let done = Arc::clone(&fast_done_f);
                    async move {
                        tokio::time::sleep(B8_FAST_SLEEP).await;
                        done.notify_one();
                        Ok(Value::from("fast-val"))
                    }
                })
                .async_resolver("Query", "slow", move |_| {
                    let done = Arc::clone(&fast_done_s);
                    async move {
                        done.notified().await;
                        tokio::time::sleep(b8_slow_hold(t0)).await;
                        Ok(Value::from("slow-val"))
                    }
                })
                .build()
                .expect("valid schema");

            let ftv1: Arc<dyn Instrumentation> = Arc::new(FederatedTracingInstrumentation::new());
            let wrapper: Arc<dyn Instrumentation> = Arc::new(PassThroughFieldWrapper);
            let req = ExecutionRequest::new(query).data(ftv1_headers());
            let req = if ftv1_first {
                req.instrumentation(ftv1).instrumentation(wrapper)
            } else {
                req.instrumentation(wrapper).instrumentation(ftv1)
            };

            let resp = execute(&schema, req).await;
            assert!(resp.errors.is_empty(), "{:?}", resp.errors);

            let obj = resp
                .data
                .as_ref()
                .and_then(Value::as_object)
                .expect("object data");
            let actual_keys: Vec<&str> = obj.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(actual_keys.as_slice(), &expected_keys);

            let trace = decode_ftv1(&resp);
            let root = trace.root.as_ref().expect("root node");
            let fast_node = find_field(root, "fast");
            let slow_node = find_field(root, "slow");
            let fast_dur_ns = fast_node.end_time.saturating_sub(fast_node.start_time);
            let slow_dur_ns = slow_node.end_time.saturating_sub(slow_node.start_time);

            assert!(
                fast_node.end_time < slow_node.end_time,
                "fast end ({}ns) must precede slow end ({}ns) (query={query}, ftv1_first={ftv1_first})",
                fast_node.end_time,
                slow_node.end_time
            );
            assert!(
                fast_dur_ns >= b8_nanos(B8_FAST_SLEEP),
                "fast covers its own sleep: {fast_dur_ns}ns (query={query}, ftv1_first={ftv1_first})"
            );
            assert!(
                slow_dur_ns >= fast_dur_ns + b8_nanos(B8_SLOW_MARGIN),
                "fast ({fast_dur_ns}ns) must not absorb slow's time ({slow_dur_ns}ns) (query={query}, ftv1_first={ftv1_first})"
            );
        }
    }
}

/// Companion wrapped list-element path (`execute_list_objects_wrapped`) with
/// `FederatedTracingInstrumentation` + `FieldWrapper`: each list item's `fast`
/// field records its own duration rather than its `slow` sibling's.
#[tokio::test]
async fn ftv1_with_field_wrapper_records_individual_list_sibling_durations() {
    use artemis_core::SchemaBuilder;

    let t0 = std::time::Instant::now();
    // Counts finished `fast` resolvers; `slow` waits for both (a watch never
    // loses a wakeup, whichever side runs first).
    let (fast_tx, fast_rx) = tokio::sync::watch::channel(0usize);
    let fast_tx = Arc::new(fast_tx);

    let schema = SchemaBuilder::new()
        .add_sdl("type Item { fast: String! slow: String! } type Query { items: [Item!]! }")
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(0))]),
                Value::object([("id", Value::Int(1))]),
            ]))
        })
        .async_resolver("Item", "fast", move |_| {
            let tx = Arc::clone(&fast_tx);
            async move {
                tokio::time::sleep(B8_FAST_SLEEP).await;
                tx.send_modify(|n| *n += 1);
                Ok(Value::from("f"))
            }
        })
        .async_resolver("Item", "slow", move |_| {
            let mut rx = fast_rx.clone();
            async move {
                rx.wait_for(|n| *n == 2).await.expect("sender alive");
                tokio::time::sleep(b8_slow_hold(t0)).await;
                Ok(Value::from("s"))
            }
        })
        .build()
        .expect("valid schema");

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { fast slow } }")
            .data(ftv1_headers())
            .instrumentation(Arc::new(FederatedTracingInstrumentation::new()))
            .instrumentation(Arc::new(PassThroughFieldWrapper)),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let trace = decode_ftv1(&resp);
    let items_node = find_field(trace.root.as_ref().expect("root node"), "items");
    for idx in 0..2u32 {
        let elem = items_node
            .child
            .iter()
            .find(|c| c.id == Some(ProtoNodeId::Index(idx)))
            .expect("list element node");
        let fast_node = find_field(elem, "fast");
        let slow_node = find_field(elem, "slow");
        let fast_dur_ns = fast_node.end_time.saturating_sub(fast_node.start_time);
        let slow_dur_ns = slow_node.end_time.saturating_sub(slow_node.start_time);
        assert!(
            fast_dur_ns >= b8_nanos(B8_FAST_SLEEP),
            "items[{idx}].fast covers its own sleep: {fast_dur_ns}ns"
        );
        assert!(
            slow_dur_ns >= fast_dur_ns + b8_nanos(B8_SLOW_MARGIN),
            "items[{idx}].fast ({fast_dur_ns}ns) must not absorb items[{idx}].slow's time ({slow_dur_ns}ns)"
        );
    }
}
