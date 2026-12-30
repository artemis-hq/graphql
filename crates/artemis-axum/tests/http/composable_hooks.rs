//! Integration tests for composable `GraphQL::and_context` and
//! `GraphQL::and_on_response` hooks, including sync/async ordering, early
//! short-circuiting, `.context` + `.and_context` interop, timeouts, and
//! cancellation mid-`.await`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::common::{GQL, post, send};
use artemis_axum::GraphQL;
use artemis_server::{Request as GqlRequest, Server, codes};
use axum::body::Body;
use axum::response::IntoResponse;
use http::{HeaderValue, Request, StatusCode};
use tower::ServiceExt;

struct Tenant(String);
struct User(String);
struct TraceId(String);
struct Role(String);

/// Extension that counts clones to prove `.context` + `.and_context` never
/// clones `Parts` or its extensions.
struct CountingExtension {
    value: String,
    clones: Arc<AtomicUsize>,
}

impl Clone for CountingExtension {
    fn clone(&self) -> Self {
        self.clones.fetch_add(1, Ordering::SeqCst);
        Self {
            value: self.value.clone(),
            clones: Arc::clone(&self.clones),
        }
    }
}

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn multi_data_server(resolver_ran: Option<Arc<AtomicBool>>) -> Server {
    Server::builder()
        .sdl(
            r"
            type Query {
                summary: String!
            }
            type Mutation {
                mutate: Boolean!
            }
            ",
        )
        .query("summary", move |ctx| {
            if let Some(flag) = &resolver_ran {
                flag.store(true, Ordering::SeqCst);
            }
            let tenant = ctx.data_opt::<Tenant>().map_or("-", |v| v.0.as_str());
            let user = ctx.data_opt::<User>().map_or("-", |v| v.0.as_str());
            let trace = ctx.data_opt::<TraceId>().map_or("-", |v| v.0.as_str());
            let role = ctx.data_opt::<Role>().map_or("-", |v| v.0.as_str());
            Ok(format!("{tenant}|{user}|{trace}|{role}"))
        })
        .mutation("mutate", |_| Ok(true))
        .build()
        .expect("valid server")
}

#[tokio::test]
async fn multiple_sync_and_context_hooks_run_in_registration_order() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let o1 = Arc::clone(&order);
    let o2 = Arc::clone(&order);
    let o3 = Arc::clone(&order);

    let svc = GraphQL::new(multi_data_server(None))
        .and_context(move |parts, req| {
            o1.lock().unwrap().push("hook-1");
            let tenant = parts
                .headers
                .get("x-tenant")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            Ok(req.data(Tenant(tenant)).data(Role("initial".into())))
        })
        .and_context(move |parts, req| {
            o2.lock().unwrap().push("hook-2");
            let user = parts
                .headers
                .get("x-user")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("anon")
                .to_owned();
            Ok(req.data(User(user)))
        })
        .and_context(move |parts, req| {
            o3.lock().unwrap().push("hook-3");
            let trace = parts
                .headers
                .get("x-trace-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("no-trace")
                .to_owned();
            // Overwrite Role set by hook-1 to verify later hook wins.
            Ok(req.data(TraceId(trace)).data(Role("overridden".into())))
        });

    let mut req = post(r#"{"query":"{ summary }"}"#, Some(GQL));
    req.headers_mut()
        .insert("x-tenant", "acme".parse().unwrap());
    req.headers_mut().insert("x-user", "ada".parse().unwrap());
    req.headers_mut()
        .insert("x-trace-id", "tr-42".parse().unwrap());

    let reply = send(svc, req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        r#"{"data":{"summary":"acme|ada|tr-42|overridden"}}"#
    );
    assert_eq!(*order.lock().unwrap(), vec!["hook-1", "hook-2", "hook-3"]);
}

#[tokio::test]
async fn mixed_sync_and_async_and_context_hooks_run_in_registration_order() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let o1 = Arc::clone(&order);
    let o2 = Arc::clone(&order);
    let o3 = Arc::clone(&order);
    let o4 = Arc::clone(&order);

    let svc = GraphQL::new(multi_data_server(None))
        // 1: sync
        .and_context(move |parts, req| {
            o1.lock().unwrap().push("sync-1");
            let tenant = parts
                .headers
                .get("x-tenant")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            Ok(req.data(Tenant(tenant)))
        })
        // 2: async
        .and_context(move |parts, req| {
            let o2 = Arc::clone(&o2);
            let user = parts
                .headers
                .get("x-user")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("anon")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                o2.lock().unwrap().push("async-2");
                Ok(req.data(User(user)))
            }
        })
        // 3: sync
        .and_context(move |parts, req| {
            o3.lock().unwrap().push("sync-3");
            let trace = parts
                .headers
                .get("x-trace-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            Ok(req.data(TraceId(trace)))
        })
        // 4: async
        .and_context(move |parts, req| {
            let o4 = Arc::clone(&o4);
            let role = parts
                .headers
                .get("x-role")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("guest")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                o4.lock().unwrap().push("async-4");
                Ok(req.data(Role(role)))
            }
        });

    let mut req = post(r#"{"query":"{ summary }"}"#, Some(GQL));
    req.headers_mut()
        .insert("x-tenant", "corp".parse().unwrap());
    req.headers_mut().insert("x-user", "grace".parse().unwrap());
    req.headers_mut()
        .insert("x-trace-id", "tr-99".parse().unwrap());
    req.headers_mut().insert("x-role", "admin".parse().unwrap());

    let reply = send(svc, req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        r#"{"data":{"summary":"corp|grace|tr-99|admin"}}"#
    );
    assert_eq!(
        *order.lock().unwrap(),
        vec!["sync-1", "async-2", "sync-3", "async-4"]
    );
}

#[tokio::test]
async fn short_circuit_on_hook_1_401_skips_subsequent_hooks_execution_and_on_response() {
    // 1. Synchronous hook 1 returns 401.
    let hook2_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let on_resp_ran = Arc::new(AtomicBool::new(false));

    let h2 = Arc::clone(&hook2_ran);
    let or = Arc::clone(&on_resp_ran);

    let sync_svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(
            |_parts, _req| Err((StatusCode::UNAUTHORIZED, "missing token").into_response()),
        )
        .and_context(move |_parts, req| {
            h2.store(true, Ordering::SeqCst);
            async move { Ok(req) }
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(sync_svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    assert_eq!(reply.body, "missing token");
    assert!(!hook2_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
    assert!(!on_resp_ran.load(Ordering::SeqCst));

    // 2. Asynchronous hook 1 returns 401.
    let hook2_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let on_resp_ran = Arc::new(AtomicBool::new(false));

    let h2 = Arc::clone(&hook2_ran);
    let or = Arc::clone(&on_resp_ran);

    let async_svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(|_parts, _req| async move {
            tokio::task::yield_now().await;
            Err((StatusCode::UNAUTHORIZED, "bad async token").into_response())
        })
        .and_context(move |_parts, req| {
            h2.store(true, Ordering::SeqCst);
            Ok(req)
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(async_svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    assert_eq!(reply.body, "bad async token");
    assert!(!hook2_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
    assert!(!on_resp_ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn short_circuit_on_hook_2_403_skips_later_hooks_and_execution() {
    // 1. Sync hook 1 succeeds, sync hook 2 returns 403.
    let hook1_ran = Arc::new(AtomicBool::new(false));
    let hook3_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let on_resp_ran = Arc::new(AtomicBool::new(false));

    let h1 = Arc::clone(&hook1_ran);
    let h3 = Arc::clone(&hook3_ran);
    let or = Arc::clone(&on_resp_ran);

    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(move |_parts, req| {
            h1.store(true, Ordering::SeqCst);
            Ok(req.data(Tenant("acme".into())))
        })
        .and_context(|_parts, _req| Err((StatusCode::FORBIDDEN, "forbidden sync").into_response()))
        .and_context(move |_parts, req| {
            h3.store(true, Ordering::SeqCst);
            Ok(req)
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    assert_eq!(reply.body, "forbidden sync");
    assert!(hook1_ran.load(Ordering::SeqCst));
    assert!(!hook3_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
    assert!(!on_resp_ran.load(Ordering::SeqCst));

    // 2. Sync hook 1 succeeds, async hook 2 returns 403.
    let hook1_ran = Arc::new(AtomicBool::new(false));
    let hook3_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));

    let h1 = Arc::clone(&hook1_ran);
    let h3 = Arc::clone(&hook3_ran);

    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(move |_parts, req| {
            h1.store(true, Ordering::SeqCst);
            Ok(req.data(Tenant("acme".into())))
        })
        .and_context(|_parts, _req| async move {
            tokio::task::yield_now().await;
            Err((StatusCode::FORBIDDEN, "forbidden async").into_response())
        })
        .and_context(move |_parts, req| {
            h3.store(true, Ordering::SeqCst);
            Ok(req)
        });

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    assert_eq!(reply.body, "forbidden async");
    assert!(hook1_ran.load(Ordering::SeqCst));
    assert!(!hook3_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));

    // 3. Async hook 1 succeeds, sync hook 2 returns 403.
    let hook1_ran = Arc::new(AtomicBool::new(false));
    let hook3_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));

    let h1 = Arc::clone(&hook1_ran);
    let h3 = Arc::clone(&hook3_ran);

    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(move |_parts, req| {
            let h1 = Arc::clone(&h1);
            async move {
                tokio::task::yield_now().await;
                h1.store(true, Ordering::SeqCst);
                Ok(req.data(Tenant("acme".into())))
            }
        })
        .and_context(|_parts, _req| {
            Err((StatusCode::FORBIDDEN, "forbidden after async").into_response())
        })
        .and_context(move |_parts, req| {
            h3.store(true, Ordering::SeqCst);
            async move { Ok(req) }
        });

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    assert_eq!(reply.body, "forbidden after async");
    assert!(hook1_ran.load(Ordering::SeqCst));
    assert!(!hook3_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn multiple_and_on_response_hooks_run_in_registration_order() {
    let svc = GraphQL::new(multi_data_server(None))
        .and_on_response(|gql, http_resp| {
            http_resp
                .headers_mut()
                .append("x-order", HeaderValue::from_static("first"));
            let ok = if gql.is_ok() { "1" } else { "0" };
            http_resp
                .headers_mut()
                .insert("x-gql-ok", HeaderValue::from_static(ok));
        })
        .and_on_response(|gql, http_resp| {
            // Observe mutation made by the first hook.
            assert_eq!(
                http_resp.headers()["x-gql-ok"],
                if gql.is_ok() { "1" } else { "0" }
            );
            http_resp
                .headers_mut()
                .append("x-order", HeaderValue::from_static("second"));
            http_resp
                .headers_mut()
                .insert("x-errors-count", HeaderValue::from(gql.errors.len()));
        })
        .and_on_response(|_gql, http_resp| {
            http_resp
                .headers_mut()
                .append("x-order", HeaderValue::from_static("third"));
        });

    // 200 OK response
    let reply = send(svc.clone(), post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::OK);
    let order: Vec<&str> = reply
        .headers
        .get_all("x-order")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(order, vec!["first", "second", "third"]);
    assert_eq!(reply.headers["x-gql-ok"], "1");
    assert_eq!(reply.headers["x-errors-count"], "0");

    // 400 validation error response
    let reply = send(svc, post(r#"{"query":"{ unknownField }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    let order: Vec<&str> = reply
        .headers
        .get_all("x-order")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(order, vec!["first", "second", "third"]);
    assert_eq!(reply.headers["x-gql-ok"], "0");
    assert_eq!(reply.headers["x-errors-count"], "1");
}

#[tokio::test]
async fn on_response_replaces_and_and_on_response_appends() {
    // `.on_response` followed by `.and_on_response` runs both in order.
    let svc = GraphQL::new(multi_data_server(None))
        .on_response(|_gql, http_resp| {
            http_resp
                .headers_mut()
                .append("x-order", HeaderValue::from_static("base"));
        })
        .and_on_response(|_gql, http_resp| {
            http_resp
                .headers_mut()
                .append("x-order", HeaderValue::from_static("extra"));
        });

    let reply = send(svc.clone(), post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    let order: Vec<&str> = reply
        .headers
        .get_all("x-order")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(order, vec!["base", "extra"]);

    // Calling `.on_response` later replaces all previously registered hooks.
    let replaced = svc.on_response(|_gql, http_resp| {
        http_resp
            .headers_mut()
            .append("x-order", HeaderValue::from_static("replaced"));
    });
    let reply = send(replaced, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    let order: Vec<&str> = reply
        .headers
        .get_all("x-order")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(order, vec!["replaced"]);
}

#[tokio::test]
async fn context_and_and_context_compose_without_cloning_parts() {
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let o_owned = Arc::clone(&order);
    let o_b1 = Arc::clone(&order);
    let o_b2 = Arc::clone(&order);
    let clones = Arc::new(AtomicUsize::new(0));

    // Register `.context` first, then `.and_context` (sync + async).
    // Documented order: borrowed hooks run first in registration order, then
    // the owned-Parts hook runs last (without cloning Parts or extensions).
    let svc = GraphQL::new(multi_data_server(None))
        .context(move |mut parts, req| {
            let o_owned = Arc::clone(&o_owned);
            async move {
                tokio::task::yield_now().await;
                o_owned.lock().unwrap().push("owned");
                let ext = parts.extensions.remove::<CountingExtension>();
                Ok(match ext {
                    Some(e) => req.data(User(e.value)),
                    None => req,
                })
            }
        })
        .and_context(move |parts, req| {
            o_b1.lock().unwrap().push("borrowed-1");
            // Borrowed hook reads the extension by reference before owned consumes Parts.
            let seen = parts
                .extensions
                .get::<CountingExtension>()
                .map_or("missing", |e| e.value.as_str());
            Ok(req.data(Tenant(format!("seen-{seen}"))))
        })
        .and_context(move |parts, req| {
            let o_b2 = Arc::clone(&o_b2);
            let trace = parts
                .headers
                .get("x-trace-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                o_b2.lock().unwrap().push("borrowed-2");
                Ok(req.data(TraceId(trace)))
            }
        });

    let mut req = post(r#"{"query":"{ summary }"}"#, Some(GQL));
    req.headers_mut()
        .insert("x-trace-id", "t-1".parse().unwrap());
    req.extensions_mut().insert(CountingExtension {
        value: "linus".into(),
        clones: Arc::clone(&clones),
    });

    let reply = send(svc.clone(), req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        r#"{"data":{"summary":"seen-linus|linus|t-1|-"}}"#
    );
    assert_eq!(
        *order.lock().unwrap(),
        vec!["borrowed-1", "borrowed-2", "owned"]
    );
    assert_eq!(clones.load(Ordering::SeqCst), 0);

    // Calling `.context` after `.and_context` replaces the entire chain.
    let replaced = svc.context(|_parts, req| Ok(req.data(Role("only-owned".into()))));
    let reply = send(replaced, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body, r#"{"data":{"summary":"-|-|-|only-owned"}}"#);
}

#[tokio::test]
async fn sync_borrowed_before_async_owned_and_async_borrowed_before_sync_owned() {
    // 1. Sync borrowed + async owned
    let svc = GraphQL::new(multi_data_server(None))
        .context(|_parts, req| async move {
            tokio::task::yield_now().await;
            Ok(req.data(User("async-owned".into())))
        })
        .and_context(|_parts, req| Ok(req.data(Tenant("sync-borrowed".into()))));

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        r#"{"data":{"summary":"sync-borrowed|async-owned|-|-"}}"#
    );

    // 2. Async borrowed + sync owned
    let svc = GraphQL::new(multi_data_server(None))
        .context(|_parts, req| Ok(req.data(User("sync-owned".into()))))
        .and_context(|_parts, req| async move {
            tokio::task::yield_now().await;
            Ok(req.data(Tenant("async-borrowed".into())))
        });

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        r#"{"data":{"summary":"async-borrowed|sync-owned|-|-"}}"#
    );
}

#[tokio::test(start_paused = true)]
async fn timeout_mid_async_chain_returns_504_and_drops_inflight_hook() {
    let hook2_dropped = Arc::new(AtomicBool::new(false));
    let hook3_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let on_resp_ran = Arc::new(AtomicBool::new(false));

    let h2_drop = Arc::clone(&hook2_dropped);
    let h3 = Arc::clone(&hook3_ran);
    let or = Arc::clone(&on_resp_ran);

    let server = Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .timeout(Some(Duration::from_millis(50)))
        .query("ok", move |_| {
            resolver_ran.store(true, Ordering::SeqCst);
            Ok(true)
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server)
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(req)
        })
        .and_context(move |_parts, req| {
            let flag = DropFlag(Arc::clone(&h2_drop));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(req)
            }
        })
        .and_context(move |_parts, req| {
            h3.store(true, Ordering::SeqCst);
            Ok(req)
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(svc, post(r#"{"query":"{ ok }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(reply.content_type(), GQL);
    assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
    assert!(hook2_dropped.load(Ordering::SeqCst));
    assert!(!hook3_ran.load(Ordering::SeqCst));
    assert!(!on_resp_ran.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn dropping_request_mid_async_chain_drops_inflight_hook_cleanly() {
    let hook1_entered = Arc::new(tokio::sync::Notify::new());
    let hook1_dropped = Arc::new(AtomicBool::new(false));
    let hook2_ran = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));

    let entered = Arc::clone(&hook1_entered);
    let h1_drop = Arc::clone(&hook1_dropped);
    let h2 = Arc::clone(&hook2_ran);

    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(move |_parts, req| {
            let entered = Arc::clone(&entered);
            let flag = DropFlag(Arc::clone(&h1_drop));
            async move {
                let _flag = flag;
                entered.notify_one();
                std::future::pending::<()>().await;
                Ok(req)
            }
        })
        .and_context(move |_parts, req| {
            h2.store(true, Ordering::SeqCst);
            Ok(req)
        });

    let req = post(r#"{"query":"{ summary }"}"#, Some(GQL));
    let mut fut = Box::pin(svc.oneshot(req));

    tokio::select! {
        _ = &mut fut => panic!("pending hook must not resolve"),
        () = hook1_entered.notified() => {}
    }

    drop(fut);
    assert!(hook1_dropped.load(Ordering::SeqCst));
    assert!(!hook2_ran.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn get_and_head_run_composable_hooks_and_preserve_mutation_guard() {
    let svc = GraphQL::new(multi_data_server(None))
        .and_context(|parts, req| {
            let tenant = parts
                .headers
                .get("x-tenant")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("none")
                .to_owned();
            Ok(req.data(Tenant(tenant)))
        })
        .and_context(|_parts, req| async move {
            // A hook may replace the request outright; data attached to the
            // fresh request reaches the resolver.
            let fresh = GqlRequest::new(req.query.clone());
            let tenant = req
                .data
                .get::<Tenant>()
                .map_or_else(String::new, |t| t.0.clone());
            Ok(fresh.data(Tenant(tenant)).data(User("via-get".into())))
        })
        .and_on_response(|_gql, http_resp| {
            http_resp
                .headers_mut()
                .insert("x-resp-1", HeaderValue::from_static("a"));
        })
        .and_on_response(|_gql, http_resp| {
            http_resp
                .headers_mut()
                .insert("x-resp-2", HeaderValue::from_static("b"));
        });

    // GET query
    let req = Request::get("/graphql?query=%7Bsummary%7D")
        .header("accept", GQL)
        .header("x-tenant", "get-co")
        .body(Body::empty())
        .unwrap();
    let reply = send(svc.clone(), req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body, r#"{"data":{"summary":"get-co|via-get|-|-"}}"#);
    assert_eq!(reply.headers["x-resp-1"], "a");
    assert_eq!(reply.headers["x-resp-2"], "b");

    // HEAD query preserves response hook headers with empty body.
    let req = Request::head("/graphql?query=%7Bsummary%7D")
        .header("accept", GQL)
        .header("x-tenant", "head-co")
        .body(Body::empty())
        .unwrap();
    let reply = send(svc.clone(), req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body, "");
    assert_eq!(reply.headers["x-resp-1"], "a");
    assert_eq!(reply.headers["x-resp-2"], "b");

    // GET mutation is still rejected with 405.
    let req = Request::get("/graphql?query=mutation%7Bmutate%7D")
        .header("accept", GQL)
        .body(Body::empty())
        .unwrap();
    let reply = send(svc, req).await;
    assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn get_hook_chain_replacing_request_with_mutation_keeps_the_restriction() {
    let mutated = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&mutated);
    let server = Server::builder()
        .sdl("type Query { ok: Boolean! } type Mutation { bump: Boolean! }")
        .query("ok", |_| Ok(true))
        .mutation("bump", move |_| {
            flag.store(true, Ordering::SeqCst);
            Ok(true)
        })
        .build()
        .unwrap();

    let svc = GraphQL::new(server)
        .and_context(|_parts, req| Ok(req))
        // The last hook swaps the GET query for a mutation: the service must
        // restrict the replaced request again after the whole chain.
        .and_context(|_parts, _req| async move {
            tokio::task::yield_now().await;
            Ok(GqlRequest::new("mutation { bump }"))
        });

    let req = Request::get("/graphql?query=%7Bok%7D")
        .header("accept", GQL)
        .body(Body::empty())
        .unwrap();
    let reply = send(svc, req).await;
    assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(reply.headers["allow"], "POST");
    assert!(!mutated.load(Ordering::SeqCst));
}

#[tokio::test]
async fn borrowed_rejection_skips_the_trailing_owned_context_hook() {
    for async_reject in [false, true] {
        let owned_ran = Arc::new(AtomicBool::new(false));
        let resolver_ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&owned_ran);

        let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran)))).context(
            move |_parts, req| {
                flag.store(true, Ordering::SeqCst);
                Ok(req)
            },
        );
        let svc = if async_reject {
            svc.and_context(|_parts, _req| async move {
                tokio::task::yield_now().await;
                Err(StatusCode::UNAUTHORIZED.into_response())
            })
        } else {
            svc.and_context(|_parts, _req| Err(StatusCode::UNAUTHORIZED.into_response()))
        };

        let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
        assert_eq!(
            reply.status,
            StatusCode::UNAUTHORIZED,
            "async: {async_reject}"
        );
        assert!(!owned_ran.load(Ordering::SeqCst), "async: {async_reject}");
        assert!(
            !resolver_ran.load(Ordering::SeqCst),
            "async: {async_reject}"
        );
    }
}

// Uses real time because `TimeoutBudget` measures elapsed
// `std::time::Instant`: the sync hook spins past the deadline itself, so the
// budget is always spent before the async hook is reached (no flakiness).
#[tokio::test]
async fn budget_spent_by_sync_hooks_skips_the_async_rest_of_the_chain() {
    let async_hook_called = Arc::new(AtomicBool::new(false));
    let owned_called = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let on_resp_ran = Arc::new(AtomicBool::new(false));

    let a = Arc::clone(&async_hook_called);
    let o = Arc::clone(&owned_called);
    let or = Arc::clone(&on_resp_ran);

    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .timeout(Some(Duration::from_millis(5)))
        .context(move |_parts, req| {
            o.store(true, Ordering::SeqCst);
            async move { Ok(req) }
        })
        .and_context(|_parts, req| {
            let deadline = req.deadline.expect("endpoint timeout sets deadline");
            while std::time::Instant::now() <= deadline {
                std::hint::spin_loop();
            }
            Ok(req)
        })
        .and_context(move |_parts, req| {
            // Not even the synchronous part of this hook may run.
            a.store(true, Ordering::SeqCst);
            async move { Ok(req) }
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
    assert!(!async_hook_called.load(Ordering::SeqCst));
    assert!(!owned_called.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
    assert!(!on_resp_ran.load(Ordering::SeqCst));
}

#[cfg(feature = "sse")]
#[tokio::test]
async fn event_streams_run_the_context_chain_but_not_response_hooks() {
    let on_resp_ran = Arc::new(AtomicBool::new(false));
    let or = Arc::clone(&on_resp_ran);

    let svc = GraphQL::new(multi_data_server(None))
        .and_context(|_parts, req| Ok(req.data(Tenant("sse-co".into()))))
        .and_context(|parts, req| {
            let user = parts
                .headers
                .get("x-user")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("anon")
                .to_owned();
            async move {
                tokio::task::yield_now().await;
                Ok(req.data(User(user)))
            }
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let mut req = post(r#"{"query":"{ summary }"}"#, Some("text/event-stream"));
    req.headers_mut().insert("x-user", "eve".parse().unwrap());
    let reply = send(svc, req).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.content_type(), "text/event-stream; charset=utf-8");
    assert!(
        reply
            .body
            .contains(r#"data: {"data":{"summary":"sse-co|eve|-|-"}}"#),
        "{}",
        reply.body
    );
    assert!(!on_resp_ran.load(Ordering::SeqCst));
}

// The tests below run on tokio's virtual clock, but deadlines are absolute
// `std::time::Instant`s. Their budgets are therefore tens of seconds (free in
// virtual time), so a stalled test runner can never use one up in real time.

#[tokio::test(start_paused = true)]
async fn sync_hook_tightening_timeout_bounds_subsequent_async_hook() {
    use tokio::time::Instant as TokioInstant;

    for endpoint_timeout in [None, Some(Duration::from_secs(10_000))] {
        for use_owned_tail in [false, true] {
            let hook2_dropped = Arc::new(AtomicBool::new(false));
            let resolver_ran = Arc::new(AtomicBool::new(false));
            let on_resp_ran = Arc::new(AtomicBool::new(false));

            let h2_drop = Arc::clone(&hook2_dropped);
            let or = Arc::clone(&on_resp_ran);

            let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
                .timeout(endpoint_timeout)
                .and_context(|_parts, req| Ok(req.timeout(Duration::from_secs(50))));
            let svc = if use_owned_tail {
                // Register owned hook first via `.context`, then prepend sync `.and_context`.
                GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
                    .timeout(endpoint_timeout)
                    .context(move |_parts, req| {
                        let flag = DropFlag(Arc::clone(&h2_drop));
                        async move {
                            let _flag = flag;
                            tokio::time::sleep(Duration::from_secs(10_000)).await;
                            Ok(req)
                        }
                    })
                    .and_context(|_parts, req| Ok(req.timeout(Duration::from_secs(50))))
            } else {
                svc.and_context(move |_parts, req| {
                    let flag = DropFlag(Arc::clone(&h2_drop));
                    async move {
                        let _flag = flag;
                        tokio::time::sleep(Duration::from_secs(10_000)).await;
                        Ok(req)
                    }
                })
            }
            .and_on_response(move |_gql, _http| {
                or.store(true, Ordering::SeqCst);
            });

            let start = TokioInstant::now();
            let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
            let elapsed = start.elapsed();

            assert_eq!(
                reply.status,
                StatusCode::GATEWAY_TIMEOUT,
                "endpoint={endpoint_timeout:?} owned_tail={use_owned_tail} body={}",
                reply.body
            );
            assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
            assert!(
                elapsed < Duration::from_secs(1_000),
                "async hook ignored 50s tightened timeout (elapsed {elapsed:?}, endpoint={endpoint_timeout:?}, owned_tail={use_owned_tail})"
            );
            assert!(hook2_dropped.load(Ordering::SeqCst));
            assert!(!resolver_ran.load(Ordering::SeqCst));
            assert!(!on_resp_ran.load(Ordering::SeqCst));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn sync_hook_expired_deadline_skips_subsequent_async_hook() {
    for endpoint_timeout in [None, Some(Duration::from_secs(10_000))] {
        for use_zero_timeout in [false, true] {
            let hook2_called = Arc::new(AtomicBool::new(false));
            let resolver_ran = Arc::new(AtomicBool::new(false));
            let on_resp_ran = Arc::new(AtomicBool::new(false));

            let h2 = Arc::clone(&hook2_called);
            let or = Arc::clone(&on_resp_ran);

            let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
                .timeout(endpoint_timeout)
                .and_context(move |_parts, req| {
                    if use_zero_timeout {
                        Ok(req.timeout(Duration::ZERO))
                    } else {
                        Ok(req.deadline(
                            std::time::Instant::now()
                                .checked_sub(Duration::from_secs(1))
                                .unwrap_or_else(std::time::Instant::now),
                        ))
                    }
                })
                .and_context(move |_parts, req| {
                    h2.store(true, Ordering::SeqCst);
                    async move { Ok(req) }
                })
                .and_on_response(move |_gql, _http| {
                    or.store(true, Ordering::SeqCst);
                });

            let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
            assert_eq!(
                reply.status,
                StatusCode::GATEWAY_TIMEOUT,
                "endpoint={endpoint_timeout:?} zero={use_zero_timeout} body={}",
                reply.body
            );
            assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
            assert!(
                !hook2_called.load(Ordering::SeqCst),
                "async hook must not be invoked when earlier sync hook already expired deadline (endpoint={endpoint_timeout:?}, zero={use_zero_timeout})"
            );
            assert!(!resolver_ran.load(Ordering::SeqCst));
            assert!(!on_resp_ran.load(Ordering::SeqCst));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn async_hook_tightening_timeout_bounds_subsequent_async_hook() {
    use tokio::time::Instant as TokioInstant;

    for endpoint_timeout in [None, Some(Duration::from_secs(10_000))] {
        for use_owned_tail in [false, true] {
            let hook2_dropped = Arc::new(AtomicBool::new(false));
            let resolver_ran = Arc::new(AtomicBool::new(false));
            let on_resp_ran = Arc::new(AtomicBool::new(false));

            let h2_drop = Arc::clone(&hook2_dropped);
            let or = Arc::clone(&on_resp_ran);

            let svc = if use_owned_tail {
                GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
                    .timeout(endpoint_timeout)
                    .context(move |_parts, req| {
                        let flag = DropFlag(Arc::clone(&h2_drop));
                        async move {
                            let _flag = flag;
                            tokio::time::sleep(Duration::from_secs(10_000)).await;
                            Ok(req)
                        }
                    })
                    .and_context(|_parts, req| async move {
                        tokio::time::sleep(Duration::from_secs(20)).await;
                        Ok(req.timeout(Duration::from_secs(50)))
                    })
            } else {
                GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
                    .timeout(endpoint_timeout)
                    .and_context(|_parts, req| async move {
                        tokio::time::sleep(Duration::from_secs(20)).await;
                        Ok(req.timeout(Duration::from_secs(50)))
                    })
                    .and_context(move |_parts, req| {
                        let flag = DropFlag(Arc::clone(&h2_drop));
                        async move {
                            let _flag = flag;
                            tokio::time::sleep(Duration::from_secs(10_000)).await;
                            Ok(req)
                        }
                    })
            }
            .and_on_response(move |_gql, _http| {
                or.store(true, Ordering::SeqCst);
            });

            let start = TokioInstant::now();
            let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
            let elapsed = start.elapsed();

            assert_eq!(
                reply.status,
                StatusCode::GATEWAY_TIMEOUT,
                "endpoint={endpoint_timeout:?} owned_tail={use_owned_tail} body={}",
                reply.body
            );
            assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
            assert!(
                elapsed < Duration::from_secs(1_000),
                "second async hook ignored first async hook's 50s tightened timeout (elapsed {elapsed:?}, endpoint={endpoint_timeout:?}, owned_tail={use_owned_tail})"
            );
            assert!(hook2_dropped.load(Ordering::SeqCst));
            assert!(!resolver_ran.load(Ordering::SeqCst));
            assert!(!on_resp_ran.load(Ordering::SeqCst));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn async_hook_expired_deadline_skips_subsequent_async_hook() {
    for endpoint_timeout in [None, Some(Duration::from_secs(10_000))] {
        let hook2_called = Arc::new(AtomicBool::new(false));
        let resolver_ran = Arc::new(AtomicBool::new(false));
        let h2 = Arc::clone(&hook2_called);

        let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
            .timeout(endpoint_timeout)
            .and_context(|_parts, req| async move {
                tokio::task::yield_now().await;
                Ok(req.deadline(
                    std::time::Instant::now()
                        .checked_sub(Duration::from_secs(1))
                        .unwrap_or_else(std::time::Instant::now),
                ))
            })
            .and_context(move |_parts, req| {
                h2.store(true, Ordering::SeqCst);
                async move { Ok(req) }
            });

        let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
        assert_eq!(
            reply.status,
            StatusCode::GATEWAY_TIMEOUT,
            "endpoint={endpoint_timeout:?} body={}",
            reply.body
        );
        assert!(
            !hook2_called.load(Ordering::SeqCst),
            "hook2 must not run after hook1 expired deadline (endpoint={endpoint_timeout:?})"
        );
        assert!(!resolver_ran.load(Ordering::SeqCst));
    }
}

#[tokio::test(start_paused = true)]
async fn mid_chain_request_replacement_keeps_endpoint_restrictions_for_next_hook() {
    use artemis_server::OperationTypes;

    for async_first in [false, true] {
        let seen_mutation_allowed = Arc::new(AtomicBool::new(true));
        let seen_deadline = Arc::new(AtomicBool::new(false));
        let seen_timeout = Arc::new(Mutex::new(None::<Duration>));

        let sma = Arc::clone(&seen_mutation_allowed);
        let sd = Arc::clone(&seen_deadline);
        let st = Arc::clone(&seen_timeout);

        let svc = GraphQL::new(multi_data_server(None)).timeout(Some(Duration::from_secs(50)));
        let svc = if async_first {
            svc.and_context(|_parts, req| async move {
                tokio::task::yield_now().await;
                Ok(GqlRequest::new(req.query))
            })
        } else {
            svc.and_context(|_parts, req| Ok(GqlRequest::new(req.query)))
        }
        .and_context(move |_parts, req| {
            sma.store(
                req.allowed_operations
                    .intersection(OperationTypes::MUTATION)
                    == OperationTypes::MUTATION,
                Ordering::SeqCst,
            );
            sd.store(req.deadline.is_some(), Ordering::SeqCst);
            *st.lock().unwrap() = req.timeout;
            Ok(req)
        });

        let req = Request::get("/graphql?query=%7Bsummary%7D")
            .header("accept", GQL)
            .body(Body::empty())
            .unwrap();
        let reply = send(svc, req).await;
        assert_eq!(reply.status, StatusCode::OK, "async_first={async_first}");
        assert!(
            !seen_mutation_allowed.load(Ordering::SeqCst),
            "hook2 observed loosened GET allowed_operations (async_first={async_first})"
        );
        assert!(
            seen_deadline.load(Ordering::SeqCst),
            "hook2 observed dropped endpoint deadline (async_first={async_first})"
        );
        assert_eq!(
            *seen_timeout.lock().unwrap(),
            Some(Duration::from_secs(50)),
            "hook2 observed dropped endpoint timeout (async_first={async_first})"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn tightened_timeout_is_shared_across_multiple_subsequent_async_hooks() {
    use tokio::time::Instant as TokioInstant;

    let hook3_dropped = Arc::new(AtomicBool::new(false));
    let resolver_ran = Arc::new(AtomicBool::new(false));
    let h3_drop = Arc::clone(&hook3_dropped);

    // No endpoint/server timeout: sync hook 1 sets 50s, async hook 2 sleeps 30s,
    // async hook 3 sleeps 30s -> 60s > 50s must time out at 50s.
    let svc = GraphQL::new(multi_data_server(Some(Arc::clone(&resolver_ran))))
        .and_context(|_parts, req| Ok(req.timeout(Duration::from_secs(50))))
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(req)
        })
        .and_context(move |_parts, req| {
            let flag = DropFlag(Arc::clone(&h3_drop));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(req)
            }
        });

    let start = TokioInstant::now();
    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    let elapsed = start.elapsed();

    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
    assert!(elapsed < Duration::from_secs(55), "elapsed={elapsed:?}");
    assert!(hook3_dropped.load(Ordering::SeqCst));
    assert!(!resolver_ran.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn async_then_sync_then_async_handoff_obeys_tightened_and_cascading_deadlines() {
    use tokio::time::Instant as TokioInstant;

    // 1. Async hook 1 tightens to 50s -> Sync hook 2 runs -> Async hook 3 hangs 10000s.
    let hook3_dropped = Arc::new(AtomicBool::new(false));
    let h3_drop = Arc::clone(&hook3_dropped);
    let svc = GraphQL::new(multi_data_server(None))
        .timeout(Some(Duration::from_secs(10_000)))
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(req.timeout(Duration::from_secs(50)))
        })
        .and_context(|_parts, req| Ok(req.data(Tenant("mid-sync".into()))))
        .and_context(move |_parts, req| {
            let flag = DropFlag(Arc::clone(&h3_drop));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10_000)).await;
                Ok(req)
            }
        });

    let start = TokioInstant::now();
    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(start.elapsed() < Duration::from_secs(1_000));
    assert!(hook3_dropped.load(Ordering::SeqCst));

    // 2. Cascading tightening: Async hook 1 tightens to 200s -> Async hook 2 sleeps 10s
    //    and tightens further to 30s -> Async hook 3 hangs 10000s (fires at ~40s, not 200s).
    let hook3_dropped = Arc::new(AtomicBool::new(false));
    let h3_drop = Arc::clone(&hook3_dropped);
    let svc = GraphQL::new(multi_data_server(None))
        .and_context(|_parts, req| async move {
            tokio::task::yield_now().await;
            Ok(req.timeout(Duration::from_secs(200)))
        })
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(req.timeout(Duration::from_secs(30)))
        })
        .and_context(move |_parts, req| {
            let flag = DropFlag(Arc::clone(&h3_drop));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10_000)).await;
                Ok(req)
            }
        });

    let start = TokioInstant::now();
    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    let elapsed = start.elapsed();
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(
        elapsed < Duration::from_secs(100),
        "cascading tightening failed (elapsed={elapsed:?})"
    );
    assert!(hook3_dropped.load(Ordering::SeqCst));

    // 3. Outer endpoint budget (50s) is never loosened when async hook 1 sleeps 40s
    //    and sets req.timeout(30s): outer timer still fires at 50s total, not 70s.
    let hook2_dropped = Arc::new(AtomicBool::new(false));
    let h2_drop = Arc::clone(&hook2_dropped);
    let svc = GraphQL::new(multi_data_server(None))
        .timeout(Some(Duration::from_secs(50)))
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(40)).await;
            Ok(req.timeout(Duration::from_secs(30)))
        })
        .and_context(move |_parts, req| {
            let flag = DropFlag(Arc::clone(&h2_drop));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10_000)).await;
                Ok(req)
            }
        });

    let start = TokioInstant::now();
    let reply = send(svc, post(r#"{"query":"{ summary }"}"#, Some(GQL))).await;
    let elapsed = start.elapsed();
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert!(
        elapsed < Duration::from_secs(55),
        "outer endpoint budget was reset (elapsed={elapsed:?})"
    );
    assert!(hook2_dropped.load(Ordering::SeqCst));
}

#[cfg(feature = "sse")]
#[tokio::test(start_paused = true)]
async fn sse_mid_chain_tightened_timeout_returns_504_gql_not_stream() {
    let on_resp_ran = Arc::new(AtomicBool::new(false));
    let or = Arc::clone(&on_resp_ran);

    let svc = GraphQL::new(multi_data_server(None))
        .and_context(|_parts, req| Ok(req.timeout(Duration::from_secs(25))))
        .and_context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_secs(5_000)).await;
            Ok(req)
        })
        .and_on_response(move |_gql, _http| {
            or.store(true, Ordering::SeqCst);
        });

    let reply = send(
        svc,
        post(r#"{"query":"{ summary }"}"#, Some("text/event-stream")),
    )
    .await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(reply.content_type(), GQL);
    assert!(reply.body.contains(codes::REQUEST_TIMEOUT));
    assert!(!on_resp_ran.load(Ordering::SeqCst));
}
