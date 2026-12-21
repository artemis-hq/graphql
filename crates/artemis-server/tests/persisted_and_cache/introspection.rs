//! End-to-end tests for `ServerBuilder::introspection(bool)` and
//! `Server::introspection()`, verifying `codes::INTROSPECTION_DISABLED`,
//! `DocumentCache` hit soundness, `RequestOutcome::ValidationFailed`, and
//! enforcement across `execute`, `execute_incremental`, `subscribe`, and APQ.

use std::sync::{Arc, Mutex};

use artemis_core::{
    ExecutionResponse, Instrumentation, InstrumentationPhases, RequestEndContext, RequestOutcome,
};
use artemis_server::{ApqConfig, DocumentCache, Request, Server, Value, codes, stream};

use crate::common::block_on;

#[derive(Default)]
struct OutcomeTracker {
    validation_failed: Mutex<usize>,
    executed: Mutex<usize>,
}

impl Instrumentation for OutcomeTracker {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        match ctx.outcome() {
            RequestOutcome::ValidationFailed => *self.validation_failed.lock().unwrap() += 1,
            RequestOutcome::Executed { .. } => *self.executed.lock().unwrap() += 1,
            _ => {}
        }
    }
}

fn build_server(
    configure: impl FnOnce(artemis_server::ServerBuilder) -> artemis_server::ServerBuilder,
) -> Server {
    let b = Server::builder()
        .sdl(
            r"
            type Query { hello: String! }
            type Subscription { ticks: Int! }
            ",
        )
        .incremental_delivery(true)
        .query("hello", |_| Ok("world"))
        .subscription("ticks", |_| Ok(stream::iter([1_i64])));
    configure(b).build().expect("valid server")
}

#[track_caller]
fn assert_introspection_disabled(resp: &ExecutionResponse) {
    assert!(resp.data.is_none(), "{}", resp.to_json_string());
    assert_eq!(resp.errors.len(), 1, "{}", resp.to_json_string());
    assert_eq!(
        resp.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::INTROSPECTION_DISABLED),
        "{}",
        resp.to_json_string()
    );
    assert!(
        !resp.errors[0].locations.is_empty(),
        "expected source location in {}",
        resp.to_json_string()
    );
}

#[test]
fn server_introspection_defaults_to_enabled() {
    assert_eq!(codes::INTROSPECTION_DISABLED, "INTROSPECTION_DISABLED");

    let server = build_server(|b| b);
    assert!(server.introspection());

    let schema_resp = block_on(server.execute(Request::new("{ __schema { queryType { name } } }")));
    assert!(schema_resp.is_ok(), "{}", schema_resp.to_json_string());

    let type_resp = block_on(server.execute(Request::new(r#"{ __type(name: "Query") { name } }"#)));
    assert!(type_resp.is_ok(), "{}", type_resp.to_json_string());
}

#[test]
fn server_introspection_disabled_blocks_cold_and_warm_cache_hits() {
    let tracker = Arc::new(OutcomeTracker::default());
    let server = build_server(|b| b.introspection(false).instrumentation(Arc::clone(&tracker)));
    assert!(!server.introspection());
    let cache = server.document_cache().expect("default document cache");

    let queries = [
        "{ __schema { types { name } } }",
        "{ s: __schema { types { name } } }",
        r#"{ __type(name: "Query") { name } }"#,
        "query { ...F } fragment F on Query { __schema { types { name } } }",
    ];

    for (idx, query) in queries.iter().enumerate() {
        let expected_count = u64::try_from(idx + 1).unwrap();
        let cold = block_on(server.execute(Request::new(*query)));
        assert_introspection_disabled(&cold);
        assert_eq!(cache.stats().misses, expected_count);

        let warm = block_on(server.execute(Request::new(*query)));
        assert_introspection_disabled(&warm);
        assert_eq!(cache.stats().hits, expected_count);
    }

    assert_eq!(
        *tracker.validation_failed.lock().unwrap(),
        queries.len() * 2
    );

    // __typename and normal fields succeed.
    let ok = block_on(server.execute(Request::new("{ __typename hello }")));
    assert!(ok.is_ok(), "{}", ok.to_json_string());
    assert_eq!(
        ok.to_json_string(),
        r#"{"data":{"__typename":"Query","hello":"world"}}"#
    );
    assert_eq!(*tracker.executed.lock().unwrap(), 1);
}

#[test]
fn server_shared_cache_warmed_with_introspection_on_still_blocks_when_off() {
    let shared_cache = Arc::new(DocumentCache::new());
    let open = build_server(|b| b.shared_document_cache(Arc::clone(&shared_cache)));
    let locked = build_server(|b| {
        b.introspection(false)
            .shared_document_cache(Arc::clone(&shared_cache))
    });

    let query = "{ __schema { queryType { name } } }";
    assert!(block_on(open.execute(Request::new(query))).is_ok());
    assert_eq!(shared_cache.stats().misses, 1);

    // Warm cache hit on locked server still rejects with INTROSPECTION_DISABLED.
    let denied = block_on(locked.execute(Request::new(query)));
    assert_introspection_disabled(&denied);
    assert_eq!(shared_cache.stats().hits, 1);

    // Streaming entry points enforce introspection(false) on warm cache hits too.
    let Err(inc_resp) = block_on(locked.execute_incremental(Request::new(query))) else {
        panic!("expected incremental introspection error");
    };
    assert_introspection_disabled(&inc_resp);

    let Err(sub_resp) = block_on(locked.subscribe(Request::new(query))) else {
        panic!("expected subscribe introspection error");
    };
    assert_introspection_disabled(&sub_resp);
}

#[test]
fn server_introspection_disabled_enforced_with_apq_fast_path() {
    let server = build_server(|b| b.introspection(false).apq(ApqConfig::default()));
    let query = "{ __schema { queryType { name } } }";

    // Cold APQ registration request -> rejected with INTROSPECTION_DISABLED.
    let first = block_on(server.execute(Request::new(query).extensions(super::apq(query))));
    assert_introspection_disabled(&first);

    // Follow-up hash-only APQ lookup -> never runs introspection even if cached.
    let second = block_on(server.execute(Request::new("").extensions(super::apq(query))));
    assert!(second.data.is_none(), "{}", second.to_json_string());
    assert_eq!(second.errors.len(), 1, "{}", second.to_json_string());
    assert_eq!(
        second.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::INTROSPECTION_DISABLED),
        "{}",
        second.to_json_string()
    );
}
