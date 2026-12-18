//! End-to-end tests for selective `ftv1` federated tracing configured via
//! [`ServerBuilder::federated_tracing`].

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_server::{
    FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingOptions, FederatedTracingRequest, Ftv1Trace,
    PathSegment, Request, Response, Server, Value, decode_ftv1,
};
use common::run;

const SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

    type Query {
        user(id: ID!): User
        boomHolder: BoomHolder
        coercionHolder: CoercionHolder
    }

    type User {
        id: ID!
        name: String!
        bio: String!
        profile: Profile!
        items: [Item!]!
    }

    type Profile {
        tagline: String!
        computedScore: Int!
    }

    type Item {
        id: Int!
        label: String!
        enriched: String!
    }

    type BoomHolder {
        ok: String!
        requiredNull: String!
    }

    type CoercionHolder {
        ok: String!
        badInt: Int!
    }

    type Product @key(fields: "upc") {
        upc: String!
        name: String!
        badge: String!
    }
"#;

fn build_server(options: FederatedTracingOptions) -> Server {
    Server::builder()
        .sdl(SDL)
        .query("user", |ctx| {
            let id = ctx.arg::<String>("id")?;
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
        .resolver("User", "bio", |_| Ok("Custom bio"))
        .resolver("Profile", "computedScore", |_| Ok(99_i32))
        .resolver("Item", "enriched", |ctx| {
            let label = ctx.parent_field::<String>("label")?;
            Ok(format!("enriched:{label}"))
        })
        .query("boomHolder", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("requiredNull", Value::Null),
            ]))
        })
        .query("coercionHolder", |_| {
            Ok(Value::object([
                ("ok", Value::from("fine")),
                ("badInt", Value::from("not-an-int")),
            ]))
        })
        .entity("Product", |_ctx, rep| {
            let upc = rep.get("upc").and_then(Value::as_str).unwrap_or("");
            Ok(Value::object([
                ("upc", Value::from(upc)),
                ("name", Value::String(format!("Product {upc}"))),
            ]))
        })
        .resolver("Product", "badge", |ctx| {
            let upc = ctx.parent_field::<String>("upc")?;
            Ok(format!("badge:{upc}"))
        })
        .federated_tracing(options)
        .build()
        .expect("valid federated server")
}

fn decode_resp_trace(resp: &Response) -> Ftv1Trace {
    let encoded = resp
        .extensions
        .get(FEDERATED_TRACING_EXTENSION_KEY)
        .and_then(Value::as_str)
        .expect("response must contain string extensions.ftv1");
    decode_ftv1(encoded).expect("valid ftv1 trace")
}

#[test]
fn server_builder_include_trivial_fields_false_end_to_end() {
    let server = build_server(FederatedTracingOptions::new().include_trivial_fields(false));

    // 1. Nested query with custom resolvers under skipped trivial object & list parents.
    let resp = run(
        &server,
        Request::new(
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
        .data(FederatedTracingRequest::Ftv1),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let trace = decode_resp_trace(&resp);
    let root = trace.root.as_ref().expect("root node");
    let member = root.child_field("member").expect("member");
    assert_eq!(member.original_field_name, "user");
    assert_eq!(member.parent_type, "Query");
    assert_eq!(member.field_type, "User");
    assert!(member.start_time <= member.end_time);
    assert!(member.end_time <= trace.duration_ns);

    assert!(member.child_field("__typename").is_none());
    assert!(member.child_field("id").is_none());
    assert!(member.child_field("fullName").is_none());

    let bio = member.child_field("bio").expect("custom User.bio");
    assert_eq!(bio.parent_type, "User");
    assert_eq!(bio.field_type, "String!");
    assert!(bio.start_time <= bio.end_time);
    assert!(bio.end_time <= trace.duration_ns);

    let profile = member.child_field("profile").expect("profile container");
    assert_eq!(profile.parent_type, "");
    assert_eq!(profile.field_type, "");
    assert_eq!(profile.original_field_name, "");
    assert_eq!(profile.start_time, 0);
    assert_eq!(profile.end_time, 0);
    assert!(profile.child_field("tagline").is_none());

    let score = profile.child_field("score").expect("custom score");
    assert_eq!(score.original_field_name, "computedScore");
    assert_eq!(score.parent_type, "Profile");
    assert_eq!(score.field_type, "Int!");
    assert!(score.start_time <= score.end_time);
    assert!(score.end_time <= trace.duration_ns);

    let items = member.child_field("items").expect("items container");
    assert_eq!(items.parent_type, "");
    assert_eq!(items.field_type, "");
    assert_eq!(items.start_time, 0);
    assert_eq!(items.end_time, 0);
    assert_eq!(items.children.len(), 2);

    for idx in 0..2 {
        let item = items.child_index(idx).expect("item index");
        assert_eq!(item.parent_type, "");
        assert_eq!(item.field_type, "");
        assert_eq!(item.start_time, 0);
        assert_eq!(item.end_time, 0);
        assert!(item.child_field("id").is_none());
        assert!(item.child_field("label").is_none());
        let enriched = item.child_field("enriched").expect("custom Item.enriched");
        assert_eq!(enriched.parent_type, "Item");
        assert_eq!(enriched.field_type, "String!");
        assert!(enriched.start_time <= enriched.end_time);
        assert!(enriched.end_time <= trace.duration_ns);
    }
}

#[test]
fn server_builder_include_trivial_fields_false_entities() {
    let server = build_server(FederatedTracingOptions::new().include_trivial_fields(false));

    // `_entities` query keeps `_entities` and custom entity fields while omitting trivial ones.
    let reps = Value::List(vec![Value::object([
        ("__typename", Value::from("Product")),
        ("upc", Value::from("p1")),
    ])]);
    let ent_resp = run(
        &server,
        Request::new(
            "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { upc name badge } } }",
        )
        .variable("reps", reps)
        .data(FederatedTracingRequest::Ftv1),
    );
    assert!(ent_resp.errors.is_empty(), "{:?}", ent_resp.errors);

    let ent_trace = decode_resp_trace(&ent_resp);
    let entities = ent_trace
        .find_path(&[PathSegment::Field("_entities".to_owned())])
        .expect("_entities node");
    assert_eq!(entities.parent_type, "Query");
    let item0 = entities.child_index(0).expect("_entities.0");
    assert_eq!(item0.start_time, 0);
    assert_eq!(item0.end_time, 0);
    assert!(item0.child_field("upc").is_none());
    assert!(item0.child_field("name").is_none());
    let badge = item0.child_field("badge").expect("custom Product.badge");
    assert_eq!(badge.parent_type, "Product");
    assert_eq!(badge.field_type, "String!");
    assert!(badge.start_time <= badge.end_time);
    assert!(badge.end_time <= ent_trace.duration_ns);
}

#[test]
fn server_builder_selective_tracing_errors_and_absent_header() {
    let predicate_calls = Arc::new(AtomicUsize::new(0));
    let predicate_calls_cb = Arc::clone(&predicate_calls);
    let server = build_server(
        FederatedTracingOptions::new()
            .include_trivial_fields(false)
            .should_trace_field(move |_| {
                predicate_calls_cb.fetch_add(1, Ordering::Relaxed);
                true
            }),
    );

    // 1. Request without `FederatedTracingRequest::Ftv1` incurs zero trace emission and zero
    // predicate evaluations.
    let untraced = run(
        &server,
        Request::new(r#"{ user(id: "1") { id name bio profile { computedScore } } }"#),
    );
    assert!(untraced.errors.is_empty(), "{:?}", untraced.errors);
    assert!(
        untraced
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .is_none()
    );
    assert_eq!(predicate_calls.load(Ordering::Relaxed), 0);

    // 2. Errors on trivial non-null and scalar coercion fields are recorded at their response paths.
    let err_resp = run(
        &server,
        Request::new("{ boomHolder { ok requiredNull } coercionHolder { ok badInt } }")
            .data(FederatedTracingRequest::Ftv1),
    );
    assert_eq!(err_resp.errors.len(), 2, "{:?}", err_resp.errors);
    let trace = decode_resp_trace(&err_resp);
    let root = trace.root.as_ref().expect("root");

    let boom = root.child_field("boomHolder").expect("boomHolder");
    assert!(boom.child_field("ok").is_none());
    let req_null = boom.child_field("requiredNull").expect("requiredNull");
    assert_eq!(req_null.errors.len(), 1);
    assert!(req_null.errors[0].message.contains("Cannot return null"));

    let coercion = root.child_field("coercionHolder").expect("coercionHolder");
    assert!(coercion.child_field("ok").is_none());
    let bad_int = coercion.child_field("badInt").expect("badInt");
    assert_eq!(bad_int.errors.len(), 1);
}

#[test]
fn server_builder_should_trace_field_ergonomics() {
    let server = build_server(
        FederatedTracingOptions::new().should_trace_field(|ctx| ctx.parent_type.name == "User"),
    );

    let resp = run(
        &server,
        Request::new(r#"{ user(id: "1") { id name profile { tagline } } }"#)
            .data(FederatedTracingRequest::Ftv1),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);

    let trace = decode_resp_trace(&resp);
    let user = trace
        .find_path(&[PathSegment::Field("user".to_owned())])
        .expect("user container");
    assert_eq!(user.parent_type, "");
    assert_eq!(user.start_time, 0);
    assert_eq!(user.end_time, 0);
    assert_eq!(user.child_field("id").expect("User.id").parent_type, "User");
    assert_eq!(
        user.child_field("name").expect("User.name").parent_type,
        "User"
    );
    let profile = user.child_field("profile").expect("User.profile");
    assert_eq!(profile.parent_type, "User");
    assert_eq!(profile.children, Vec::new());
}
