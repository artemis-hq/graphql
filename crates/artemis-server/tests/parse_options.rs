//! Forwarding smoke tests for `ServerBuilder::parse_options` across
//! execution, subscriptions, incremental delivery, `DocumentCache`, and APQ
//! (`Route::Resolve`). Parser limit semantics are covered exhaustively in
//! `artemis-parser` and `artemis-core`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::persisted::PERSISTED_QUERY_NOT_FOUND_MESSAGE;
use artemis_server::{
    ApqConfig, DEFAULT_PARSE_OPTIONS, DocumentCacheConfig, OrderedMap, ParseOptions, Request,
    Server, Value, codes, sha256_hex, stream,
};

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("tokio runtime")
        .block_on(fut)
}

fn build_server(
    configure: impl FnOnce(artemis_server::ServerBuilder) -> artemis_server::ServerBuilder,
) -> Server {
    let sdl = r"
        type Query { a: Int! }
        type Subscription { ticks: Int! }
    ";
    let builder = Server::builder()
        .sdl(sdl)
        .incremental_delivery(true)
        .query("a", |_| Ok(1))
        .subscription("ticks", |_| Ok(stream::iter([1_i64])));
    configure(builder).build().expect("valid server")
}

fn apq_exts(hash: &str) -> OrderedMap<String, Value> {
    let mut exts = OrderedMap::new();
    exts.insert(
        "persistedQuery".to_owned(),
        Value::object([
            ("version", Value::Int(1)),
            ("sha256Hash", Value::from(hash)),
        ]),
    );
    exts
}

struct CountParse(Arc<AtomicUsize>);

impl artemis_core::Instrumentation for CountParse {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::PARSE
    }

    fn on_parse_start(&self, _source: &str) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn parse_options_forwarded_across_entry_points_and_apq() {
    assert_eq!(build_server(|b| b).parse_options(), DEFAULT_PARSE_OPTIONS);
    assert_eq!(
        build_server(|b| b.parse_options(ParseOptions::default())).parse_options(),
        ParseOptions::default()
    );

    for cache_enabled in [false, true] {
        let server = build_server(|b| {
            let b = if cache_enabled {
                b.document_cache(Some(DocumentCacheConfig::default()))
            } else {
                b.document_cache(None)
            };
            b.parse_options(ParseOptions {
                max_tokens: Some(4),
                ..DEFAULT_PARSE_OPTIONS
            })
        });

        // `execute`: 3 tokens succeeds, >4 tokens fails without caching.
        assert!(block_on(server.execute(Request::new("{ a }"))).is_ok());
        let exec_err = block_on(server.execute(Request::new("{ a b: a }")));
        assert!(exec_err.data.is_none() && exec_err.errors[0].message.contains("tokens"));
        if let Some(cache) = server.document_cache() {
            assert!(cache.peek("{ a b: a }").is_none());
        }

        // `subscribe`: 4 tokens succeeds, >4 tokens fails.
        let mut sub_ok = block_on(server.subscribe(Request::new("subscription { ticks }")))
            .expect("4-token subscription within limit");
        let item = block_on(sub_ok.next()).expect("subscription event");
        assert_eq!(item.data, Some(Value::object([("ticks", Value::Int(1))])));

        let Err(sub_err) = block_on(server.subscribe(Request::new("subscription { t: ticks }")))
        else {
            panic!("[cache={cache_enabled}] subscribe must reject >4 tokens");
        };
        assert!(sub_err.data.is_none() && !sub_err.errors.is_empty());
        assert!(sub_err.errors[0].message.contains("tokens"));

        // `execute_incremental`: 3 tokens succeeds, >4 tokens fails.
        let mut inc_ok = block_on(server.execute_incremental(Request::new("{ a }")))
            .expect("3-token incremental query within limit");
        let payload = block_on(inc_ok.next()).expect("incremental response");
        assert_eq!(payload.data, Some(Value::object([("a", Value::Int(1))])));

        let Err(inc_err) =
            block_on(server.execute_incremental(Request::new("{ ... @defer { a } }")))
        else {
            panic!("[cache={cache_enabled}] execute_incremental must reject >4 tokens");
        };
        assert!(inc_err.data.is_none() && !inc_err.errors.is_empty());
        assert!(inc_err.errors[0].message.contains("tokens"));
    }

    // APQ (`Route::Resolve`) with `DocumentCache` enabled enforces `parse_options`
    // on both plain queries and APQ registrations without storing rejected queries.
    let parses_seen = Arc::new(AtomicUsize::new(0));
    let apq_server = build_server(|b| {
        let parses_seen = Arc::clone(&parses_seen);
        b.apq(ApqConfig::default())
            .parse_options(ParseOptions {
                max_tokens: Some(4),
                ..DEFAULT_PARSE_OPTIONS
            })
            .instrumentation(CountParse(parses_seen))
    });

    // Plain query over APQ route.
    let plain_bad = block_on(apq_server.execute(Request::new("{ a b: a }")));
    assert!(plain_bad.data.is_none() && !plain_bad.errors.is_empty());
    assert!(plain_bad.errors[0].message.contains("tokens"));

    // APQ registration with >4 tokens fails and does NOT register into APQ.
    let bad_query = "{ a b: a }";
    let bad_hash = sha256_hex(bad_query.as_bytes());
    let reg_bad =
        block_on(apq_server.execute(Request::new(bad_query).extensions(apq_exts(&bad_hash))));
    assert!(reg_bad.data.is_none() && !reg_bad.errors.is_empty());
    assert!(reg_bad.errors[0].message.contains("tokens"));

    let lookup_bad = block_on(apq_server.execute(Request::new("").extensions(apq_exts(&bad_hash))));
    assert_eq!(
        lookup_bad.errors[0].message,
        PERSISTED_QUERY_NOT_FOUND_MESSAGE
    );
    assert_eq!(
        lookup_bad.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::PERSISTED_QUERY_NOT_FOUND)
    );

    // APQ registration within 4 tokens succeeds and serves subsequent hash-only hits.
    let good_query = "{ a }";
    let good_hash = sha256_hex(good_query.as_bytes());
    let reg_ok =
        block_on(apq_server.execute(Request::new(good_query).extensions(apq_exts(&good_hash))));
    assert!(reg_ok.is_ok(), "{:?}", reg_ok.errors);
    let hit = block_on(apq_server.execute(Request::new("").extensions(apq_exts(&good_hash))));
    assert!(hit.is_ok(), "{:?}", hit.errors);
    assert_eq!(hit.data, Some(Value::object([("a", Value::Int(1))])));
    assert!(parses_seen.load(Ordering::SeqCst) >= 1);
}
