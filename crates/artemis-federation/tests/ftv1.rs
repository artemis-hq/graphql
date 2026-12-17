//! Integration tests for Apollo federated tracing (`ftv1`), decoding every
//! produced `extensions.ftv1` string with independent `base64` + `prost`
//! decoders whose message definitions mirror `reports.proto` and
//! `google/protobuf/timestamp.proto`.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    let subgraph = SubgraphBuilder::new()
        .add_sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { slow: String! fast: String! }
            "#,
        )
        .async_resolver("Query", "slow", |_| async {
            tokio::time::sleep(Duration::from_millis(15)).await;
            Ok(Value::from("slow"))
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
        execute(
            subgraph.schema(),
            ExecutionRequest::new("{ fast }")
                .data(ftv1_headers())
                .instrumentation(tracer),
        ),
    );

    let t_slow = decode_ftv1(&r_slow);
    let t_fast = decode_ftv1(&r_fast);

    let root_slow = t_slow.root.unwrap();
    let root_fast = t_fast.root.unwrap();
    assert_eq!(root_slow.child.len(), 1);
    assert_eq!(find_field(&root_slow, "slow").r#type, "String!");
    assert!(
        t_slow.duration_ns >= 10_000_000,
        "slow trace took {}ns",
        t_slow.duration_ns
    );

    assert_eq!(root_fast.child.len(), 1);
    assert_eq!(find_field(&root_fast, "fast").r#type, "String!");
}

// ---------------------------------------------------------------------------
// Implicit-state regressions (spec/README.md, TraceLifecycleAsIs.tla).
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
    assert!(!failed.errors[0].locations.is_empty());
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
