//! Integration tests for `ServerBuilder::parse_options` and `Server::parse_options`
//! across execution, subscriptions, incremental delivery, APQ, and `DocumentCache`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::persisted::PERSISTED_QUERY_NOT_FOUND_MESSAGE;
use artemis_server::{
    ApqConfig, DEFAULT_MAX_COMMENTS, DEFAULT_MAX_SOURCE_LENGTH, DEFAULT_MAX_TOKENS,
    DEFAULT_PARSE_OPTIONS, DocumentCacheConfig, OrderedMap, ParseOptions, Request, Server, Value,
    codes, sha256_hex, stream,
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
        type Query {
            a: Int!
            b: Int!
            node: Node!
            echo(x: [[Int]]): Int!
        }
        type Node {
            a: Int!
            child: Node
        }
        type Subscription {
            ticks: Int!
        }
    ";
    let node_val = || Value::object([("a", Value::Int(1))]);
    let builder = Server::builder()
        .sdl(sdl)
        .incremental_delivery(true)
        .query("a", |_| Ok(1))
        .query("b", |_| Ok(2))
        .query("node", move |_| Ok(node_val()))
        .query("echo", |_| Ok(1))
        .resolver("Node", "child", move |_| Ok(node_val()))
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
fn server_defaults_to_default_parse_options_and_allows_overriding() {
    let default_server = build_server(|b| b);
    assert_eq!(default_server.parse_options(), DEFAULT_PARSE_OPTIONS);
    assert_eq!(DEFAULT_PARSE_OPTIONS.max_tokens, Some(DEFAULT_MAX_TOKENS));
    assert_eq!(
        DEFAULT_PARSE_OPTIONS.max_comments,
        Some(DEFAULT_MAX_COMMENTS)
    );
    assert_eq!(
        DEFAULT_PARSE_OPTIONS.max_source_bytes,
        Some(DEFAULT_MAX_SOURCE_LENGTH)
    );

    let mut many_comments = String::new();
    for _ in 0..=DEFAULT_MAX_COMMENTS {
        many_comments.push_str("#\n");
    }
    many_comments.push_str("{ a }");

    let rejected = block_on(default_server.execute(Request::new(many_comments.clone())));
    assert!(rejected.data.is_none() && !rejected.errors.is_empty());
    assert!(
        rejected.errors[0].message.contains("comments"),
        "expected comment limit error, got: {:?}",
        rejected.errors
    );

    // Passing `ParseOptions::default()` lifts the default request caps.
    let relaxed = build_server(|b| b.parse_options(ParseOptions::default()));
    assert_eq!(relaxed.parse_options(), ParseOptions::default());
    let accepted = block_on(relaxed.execute(Request::new(many_comments)));
    assert!(accepted.is_ok(), "{:?}", accepted.errors);
    assert_eq!(accepted.data, Some(Value::object([("a", Value::Int(1))])));

    // Raising `max_tokens` for local/dev introspection queries.
    let dev_options = ParseOptions {
        max_tokens: Some(200_000),
        ..DEFAULT_PARSE_OPTIONS
    };
    let dev_server = build_server(|b| b.parse_options(dev_options));
    assert_eq!(dev_server.parse_options(), dev_options);
}

#[test]
fn max_tokens_enforced_with_document_cache_disabled_and_enabled() {
    let options = ParseOptions {
        max_tokens: Some(10),
        ..DEFAULT_PARSE_OPTIONS
    };

    // 10 tokens: `{`, `a`, `b`, `c`, `:`, `a`, `d`, `:`, `a`, `}`
    let within_limit = "{ a b c: a d: a }";
    // 12 tokens: `{`, `a`, `b`, `:`, `a`, `c`, `:`, `a`, `d`, `:`, `a`, `}`
    let over_limit = "{ a b: a c: a d: a }";

    let configs: [(&str, Option<DocumentCacheConfig>); 3] = [
        ("disabled", None),
        ("default_enabled", None), // sentinel replaced below
        ("explicit_enabled", Some(DocumentCacheConfig::default())),
    ];

    for (label, cfg) in configs {
        let server = build_server(|b| {
            let b = b.parse_options(options);
            match (label, cfg) {
                ("disabled", None) => b.document_cache(None),
                ("default_enabled", _) => b,
                (_, Some(c)) => b.document_cache(Some(c)),
                _ => unreachable!(),
            }
        });
        assert_eq!(server.document_cache().is_some(), label != "disabled");

        let ok = block_on(server.execute(Request::new(within_limit)));
        assert!(ok.is_ok(), "[{label}] expected ok, got: {:?}", ok.errors);
        assert_eq!(
            ok.data,
            Some(Value::object([
                ("a", Value::Int(1)),
                ("b", Value::Int(2)),
                ("c", Value::Int(1)),
                ("d", Value::Int(1)),
            ]))
        );

        let err = block_on(server.execute(Request::new(over_limit)));
        assert!(
            err.data.is_none() && !err.errors.is_empty(),
            "[{label}] expected parse limit error, got: {err:?}"
        );
        assert!(
            err.errors[0].message.contains("tokens"),
            "[{label}] expected token limit error, got: {:?}",
            err.errors
        );
        assert!(
            !err.errors[0].locations.is_empty(),
            "[{label}] expected parse location on error: {:?}",
            err.errors
        );

        if let Some(cache) = server.document_cache() {
            assert!(
                cache.peek(over_limit).is_none(),
                "[{label}] rejected document must not be cached"
            );

            // Repeat rejected request must still fail (cannot bypass via cache).
            let err_again = block_on(server.execute(Request::new(over_limit)));
            assert!(err_again.data.is_none() && !err_again.errors.is_empty());
            assert!(err_again.errors[0].message.contains("tokens"));

            // Accepted query hits cache on repeat call.
            let ok_again = block_on(server.execute(Request::new(within_limit)));
            assert!(ok_again.is_ok(), "{:?}", ok_again.errors);
            assert!(
                cache.stats().hits >= 1,
                "[{label}] expected cache hit on valid query"
            );
        }
    }
}

#[test]
fn max_nesting_depth_and_max_source_bytes_enforced_with_and_without_document_cache() {
    for cache_enabled in [false, true] {
        let configure_cache = |b: artemis_server::ServerBuilder| {
            if cache_enabled {
                b.document_cache(Some(DocumentCacheConfig::default()))
            } else {
                b.document_cache(None)
            }
        };

        // 1. `max_nesting_depth`: parser nesting limit (selection sets + input lists/objects),
        // distinct from `ServerBuilder::max_depth` (default 50).
        let depth_server = build_server(|b| {
            configure_cache(b).parse_options(ParseOptions {
                max_nesting_depth: 2,
                ..DEFAULT_PARSE_OPTIONS
            })
        });

        assert!(block_on(depth_server.execute(Request::new("{ node { a } }"))).is_ok());
        assert!(block_on(depth_server.execute(Request::new("{ echo(x: [1]) }"))).is_ok());

        for deep_query in ["{ node { child { a } } }", "{ echo(x: [[1]]) }"] {
            let err = block_on(depth_server.execute(Request::new(deep_query)));
            assert!(
                err.data.is_none() && !err.errors.is_empty(),
                "[cache={cache_enabled}] expected nesting error for {deep_query}"
            );
            assert!(
                err.errors[0]
                    .message
                    .contains("maximum parser nesting depth of 2 exceeded"),
                "[cache={cache_enabled}] unexpected error: {:?}",
                err.errors
            );
            if let Some(cache) = depth_server.document_cache() {
                assert!(cache.peek(deep_query).is_none());
                let repeat = block_on(depth_server.execute(Request::new(deep_query)));
                assert!(repeat.data.is_none() && !repeat.errors.is_empty());
            }
        }

        // 2. `max_source_bytes`: checked prior to lexing, even for 3-token queries.
        let bytes_server = build_server(|b| {
            configure_cache(b).parse_options(ParseOptions {
                max_source_bytes: Some(16),
                ..DEFAULT_PARSE_OPTIONS
            })
        });

        assert!(block_on(bytes_server.execute(Request::new("{ a }"))).is_ok());

        let long_query = "{ a              }";
        assert!(long_query.len() > 16);
        let err = block_on(bytes_server.execute(Request::new(long_query)));
        assert!(err.data.is_none() && !err.errors.is_empty());
        assert!(
            err.errors[0].message.contains("bytes"),
            "[cache={cache_enabled}] expected byte-limit error, got: {:?}",
            err.errors
        );
        if let Some(cache) = bytes_server.document_cache() {
            assert!(cache.peek(long_query).is_none());
            let repeat = block_on(bytes_server.execute(Request::new(long_query)));
            assert!(repeat.data.is_none() && !repeat.errors.is_empty());
        }
    }
}

#[test]
fn parse_options_enforced_across_subscribe_incremental_and_apq() {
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

        // `subscribe`: 4 tokens succeeds, 5+ tokens fails.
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
