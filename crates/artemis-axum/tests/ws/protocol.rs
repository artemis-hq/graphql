//! `graphql-transport-ws` conformance, driven in process over an in-memory
//! socket (`GraphQLWs::serve`), with tokio's clock paused so timeouts and
//! keep-alives run without sleeping. "PROTOCOL.md" is `graphql-ws`'s
//! protocol document. The same protocol over a real loopback socket with a
//! real WebSocket client is `tests/ws_loopback.rs`.

use std::sync::Arc;
use std::time::Duration;

use crate::streaming_support::{Probe, Received, User, server};
use crate::{complete, connect, connect_with, next, settle, upgrade_parts};
use artemis_axum::Shutdown;
use artemis_axum::ws::{
    ConnectionData, ConnectionInit, ConnectionRejection, GraphQLWs, close_code,
};
use artemis_core::{GraphQLError, OrderedMap, Value};
use axum::extract::ws::Message;

fn ws() -> (GraphQLWs, Arc<Probe>) {
    let (server, probe) = server();
    (GraphQLWs::new(server), probe)
}

mod connection_init {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn is_acknowledged_without_a_hook() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init","payload":{"any":"thing"}}"#);
        conn.expect(r#"{"type":"connection_ack"}"#).await;
    }

    #[tokio::test(start_paused = true)]
    async fn hook_sees_payload_and_upgrade_parts_and_its_data_reaches_operations() {
        let (server, _) = server();
        let ws = GraphQLWs::new(server).on_connection_init(|init| {
            let header = init.parts().headers["x-user"].to_str().unwrap().to_owned();
            let Some(Value::String(token)) = init.payload_field("token") else {
                return Err(ConnectionRejection::default());
            };
            let mut ack = OrderedMap::new();
            ack.insert("via".to_owned(), Value::from(header));
            Ok(ConnectionData::new()
                .data(User(token.clone()))
                .ack_payload(ack))
        });
        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init","payload":{"token":"ada"}}"#);
        conn.expect(r#"{"type":"connection_ack","payload":{"via":"header-user"}}"#)
            .await;
        conn.subscribe("q", "{ me }");
        conn.expect(&next("q", r#"{"data":{"me":"ada"}}"#)).await;
        conn.expect(&complete("q")).await;
        conn.subscribe("s", "subscription { me }");
        conn.expect(&next("s", r#"{"data":{"me":"ada"}}"#)).await;
        conn.expect(&complete("s")).await;
    }

    #[allow(clippy::needless_pass_by_value)]
    fn sync_init_item(init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
        let header = init.parts().headers["x-user"].to_str().unwrap().to_owned();
        let Some(Value::String(token)) = init.payload_field("token") else {
            return Err(ConnectionRejection::default());
        };
        Ok(ConnectionData::new().data(User(format!("{header}:{token}"))))
    }

    async fn async_init_item(init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
        tokio::task::yield_now().await;
        sync_init_item(init)
    }

    #[tokio::test(start_paused = true)]
    async fn plain_sync_and_async_fn_items_and_init_used_after_await() {
        let (srv, _) = server();

        // Plain sync function item.
        let sync_ws = GraphQLWs::new(srv.clone()).on_connection_init(sync_init_item);
        let conn = connect(&sync_ws);
        conn.send(r#"{"type":"connection_init","payload":{"token":"sync"}}"#);
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.subscribe("1", "{ me }");
        conn.expect(&next("1", r#"{"data":{"me":"header-user:sync"}}"#))
            .await;
        conn.expect(&complete("1")).await;

        // Plain `async fn` item using `init.parts()` and `init.payload_field()` after `.await`.
        let async_item_ws = GraphQLWs::new(srv.clone()).on_connection_init(async_init_item);
        let conn = connect(&async_item_ws);
        conn.send(r#"{"type":"connection_init","payload":{"token":"item"}}"#);
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.subscribe("1", "{ me }");
        conn.expect(&next("1", r#"{"data":{"me":"header-user:item"}}"#))
            .await;
        conn.expect(&complete("1")).await;

        // Unannotated async closure using `init` after `.await`.
        let async_closure_ws = GraphQLWs::new(srv).on_connection_init(|init| async move {
            tokio::task::yield_now().await;
            let header = init.parts().headers["x-user"].to_str().unwrap();
            let token = match init.payload_field("token") {
                Some(Value::String(t)) => t.as_str(),
                _ => return Err(ConnectionRejection::new("missing token")),
            };
            Ok(ConnectionData::new().data(User(format!("{header}:{token}"))))
        });
        let conn = connect(&async_closure_ws);
        conn.send(r#"{"type":"connection_init","payload":{"token":"closure"}}"#);
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.subscribe("1", "{ me }");
        conn.expect(&next("1", r#"{"data":{"me":"header-user:closure"}}"#))
            .await;
        conn.expect(&complete("1")).await;
    }

    #[tokio::test(start_paused = true)]
    async fn rejection_closes_with_4403_and_the_reason() {
        let (server, _) = server();
        let ws = GraphQLWs::new(server)
            .on_connection_init(|_| Err(ConnectionRejection::new("bad token")));
        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(close_code::FORBIDDEN, "bad token").await;
    }

    #[tokio::test(start_paused = true)]
    async fn async_hook_answers_pings_meanwhile_and_refuses_subscribe() {
        let (server, _) = server();
        let ws = GraphQLWs::new(server).on_connection_init(|_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(ConnectionData::new().data(User("late".into())))
        });
        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.sync().await;
        // The hook finishes (time auto-advances), then the ack.
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.subscribe("1", "{ me }");
        conn.expect(&next("1", r#"{"data":{"me":"late"}}"#)).await;

        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.subscribe("1", "{ me }");
        conn.expect_close(close_code::UNAUTHORIZED, "Unauthorized")
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn async_rejection_and_panics() {
        let (server, _) = server();
        let rejecting = GraphQLWs::new(server.clone())
            .on_connection_init(|_| async { Err(ConnectionRejection::default()) });
        let conn = connect(&rejecting);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(close_code::FORBIDDEN, "Forbidden").await;

        let panicking = GraphQLWs::new(server.clone())
            .on_connection_init(|_| -> Result<_, _> { panic!("hook") });
        let conn = connect(&panicking);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(close_code::INTERNAL_SERVER_ERROR, "Internal server error")
            .await;

        let panicking_async = GraphQLWs::new(server).on_connection_init(|_| async {
            panic!("async hook");
            #[allow(unreachable_code)]
            Ok(ConnectionData::new())
        });
        let conn = connect(&panicking_async);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(close_code::INTERNAL_SERVER_ERROR, "Internal server error")
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn times_out_with_4408() {
        let (ws, _) = ws();
        let ws = ws.connection_init_timeout(Duration::from_millis(500));
        let conn = connect(&ws);
        let started = tokio::time::Instant::now();
        conn.expect_close(
            close_code::CONNECTION_INITIALISATION_TIMEOUT,
            "Connection initialisation timeout",
        )
        .await;
        assert_eq!(started.elapsed(), Duration::from_millis(500));
        // A ping does not reset it.
        let conn = connect(&ws);
        tokio::time::sleep(Duration::from_millis(400)).await;
        conn.sync().await;
        conn.expect_close(
            close_code::CONNECTION_INITIALISATION_TIMEOUT,
            "Connection initialisation timeout",
        )
        .await;
        // Once received, it no longer applies (even while the hook runs).
        let slow = GraphQLWs::new(server().0)
            .connection_init_timeout(Duration::from_millis(500))
            .on_connection_init(|_| async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Ok(ConnectionData::new())
            });
        let conn = connect(&slow);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect(r#"{"type":"connection_ack"}"#).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_init_closes_with_4429() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(
            close_code::TOO_MANY_INITIALISATION_REQUESTS,
            "Too many initialisation requests",
        )
        .await;
        // Also while the first is being handled.
        let (server, _) = server();
        let slow = GraphQLWs::new(server).on_connection_init(|_| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(ConnectionData::new())
        });
        let conn = connect(&slow);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.send(r#"{"type":"connection_init"}"#);
        conn.expect_close(
            close_code::TOO_MANY_INITIALISATION_REQUESTS,
            "Too many initialisation requests",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_before_ack_closes_with_4401() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.subscribe("1", "subscription { forever }");
        conn.expect_close(close_code::UNAUTHORIZED, "Unauthorized")
            .await;
        assert_eq!(probe.live(), 0, "nothing was subscribed");
    }

    #[tokio::test(start_paused = true)]
    async fn complete_before_ack_is_ignored() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.complete("1");
        conn.init().await;
    }
}

mod ping_pong {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn pings_are_answered_with_their_payload_at_any_time() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.send(r#"{"type":"ping"}"#);
        conn.expect(r#"{"type":"pong"}"#).await;
        conn.send(r#"{"type":"ping","payload":null}"#);
        conn.expect(r#"{"type":"pong"}"#).await;
        conn.init().await;
        conn.send(r#"{"type":"ping","payload":{"n":[1,2]}}"#);
        conn.expect(r#"{"type":"pong","payload":{"n":[1,2]}}"#)
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn pongs_are_ignored() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.send(r#"{"type":"pong"}"#);
        conn.send(r#"{"type":"pong","payload":{"x":1}}"#);
        conn.init().await;
        conn.send(r#"{"type":"pong"}"#);
        conn.sync().await;
    }

    #[tokio::test(start_paused = true)]
    async fn keep_alive_pings_once_acknowledged() {
        let (ws, _) = ws();
        let ws = ws.keep_alive(Some(Duration::from_secs(10)));
        let conn = connect(&ws);
        let start = tokio::time::Instant::now();
        conn.init().await;
        conn.expect(r#"{"type":"ping"}"#).await;
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        conn.expect(r#"{"type":"ping"}"#).await;
        assert_eq!(start.elapsed(), Duration::from_secs(20));
        // Not before the ack: the init timeout fires first.
        let conn = connect(&ws.connection_init_timeout(Duration::from_secs(30)));
        conn.expect_close(
            close_code::CONNECTION_INITIALISATION_TIMEOUT,
            "Connection initialisation timeout",
        )
        .await;
    }

    /// Regression (`spec/WsDriver.tla`, `ControlBounded`): a
    /// client that stopped reading got a keep-alive `ping` queued every
    /// interval, forever. A `ping` is no longer queued while the previous
    /// one is unsent.
    #[tokio::test(start_paused = true)]
    async fn keep_alive_queues_one_ping_for_a_client_that_does_not_read() {
        let (ws, _) = ws();
        let ws = ws.keep_alive(Some(Duration::from_secs(1)));
        // The socket holds one message: the ack fills it.
        let conn = connect_with(&ws, 1);
        conn.send(r#"{"type":"connection_init"}"#);
        tokio::time::sleep(Duration::from_secs(100)).await;
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.expect(r#"{"type":"ping"}"#).await;
        // Nothing else was queued: the next message is a reply to ours.
        conn.send(r#"{"type":"ping","payload":{"sync":true}}"#);
        conn.expect(r#"{"type":"pong","payload":{"sync":true}}"#)
            .await;
        // Pings resume at the interval once the client reads.
        let at = tokio::time::Instant::now();
        conn.expect(r#"{"type":"ping"}"#).await;
        assert!(at.elapsed() <= Duration::from_secs(1));
    }
}

mod operations {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_subscription_streams_next_then_complete() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("a", "subscription { count(to: 3) }");
        for n in 0..3 {
            conn.expect(&next("a", &format!(r#"{{"data":{{"count":{n}}}}}"#)))
                .await;
        }
        conn.expect(&complete("a")).await;
        settle(&probe).await;
    }

    #[tokio::test(start_paused = true)]
    async fn queries_and_mutations_send_one_next_then_complete() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("q", "{ hello }");
        conn.expect(&next("q", r#"{"data":{"hello":"world"}}"#))
            .await;
        conn.expect(&complete("q")).await;
        conn.subscribe("m", "mutation { incr(by: 1) }");
        conn.expect(&next("m", r#"{"data":{"incr":2}}"#)).await;
        conn.expect(&complete("m")).await;
    }

    #[tokio::test(start_paused = true)]
    async fn request_errors_are_one_error_message_without_complete() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("v", "subscription { nope }");
        let Received::Json(error) = conn.recv().await else {
            panic!("expected an error message")
        };
        let error = error.as_object().unwrap();
        assert_eq!(error.get("id"), Some(&Value::from("v")));
        assert_eq!(error.get("type"), Some(&Value::from("error")));
        let payload = error.get("payload").unwrap().as_list().unwrap();
        assert_eq!(payload.len(), 1);
        assert!(
            payload[0]
                .as_object()
                .unwrap()
                .get("message")
                .unwrap()
                .as_str()
                .unwrap()
                .contains("nope")
        );
        conn.subscribe("p", "subscription {");
        assert!(
            conn.recv()
                .await
                .text()
                .starts_with(r#"{"id":"p","type":"error","payload":[{"message":"#)
        );
        conn.subscribe("r", "subscription { refused }");
        conn.expect(
            r#"{"id":"r","type":"error","payload":[{"message":"not allowed","locations":[{"line":1,"column":16}],"path":["refused"],"extensions":{"code":"FORBIDDEN"}}]}"#,
        )
        .await;
        conn.subscribe("x", "query($n: Int!) { hello }");
        assert!(
            conn.recv()
                .await
                .text()
                .starts_with(r#"{"id":"x","type":"error""#)
        );
        // No complete for any of them; the connection is fine.
        conn.sync().await;
        assert_eq!(probe.live(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_error_ends_the_stream_with_a_response_then_complete() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("e", "subscription { late(error: true) }");
        conn.expect(&next("e", r#"{"data":{"late":1}}"#)).await;
        let last = conn.recv().await.text();
        assert!(
            last.starts_with(
                r#"{"id":"e","type":"next","payload":{"errors":[{"message":"source failed""#
            ),
            "{last}"
        );
        conn.expect(&complete("e")).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_source_ends_with_an_error_message() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("b", "subscription { boom }");
        conn.expect(r#"{"id":"b","type":"error","payload":[{"message":"Internal server error"}]}"#)
            .await;
        settle(&probe).await;
        conn.subscribe("b", "{ hello }");
        conn.expect(&next("b", r#"{"data":{"hello":"world"}}"#))
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_duplicate_active_id_closes_with_4409() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("dup", "subscription { feed }");
        conn.sync().await;
        conn.subscribe("dup", "subscription { feed }");
        conn.expect_close(
            close_code::SUBSCRIBER_ALREADY_EXISTS,
            "Subscriber for dup already exists",
        )
        .await;
        settle(&probe).await;
    }

    #[tokio::test(start_paused = true)]
    async fn ids_are_reusable_once_complete() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.init().await;
        for _ in 0..3 {
            conn.subscribe("same", "subscription { count(to: 1) }");
            conn.expect(&next("same", r#"{"data":{"count":0}}"#)).await;
            conn.expect(&complete("same")).await;
        }
        // And after the client completed it.
        conn.subscribe("same", "subscription { feed }");
        conn.sync().await;
        conn.complete("same");
        conn.subscribe("same", "{ hello }");
        conn.expect(&next("same", r#"{"data":{"hello":"world"}}"#))
            .await;
        conn.expect(&complete("same")).await;
        // And after an error.
        conn.subscribe("err", "{ nope }");
        assert!(conn.recv().await.text().contains(r#""type":"error""#));
        conn.subscribe("err", "{ hello }");
        conn.expect(&next("err", r#"{"data":{"hello":"world"}}"#))
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn many_concurrent_operations_interleave() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        for i in 0..50 {
            conn.subscribe(&format!("f{i}"), "subscription { feed }");
        }
        conn.sync().await;
        while probe.feeds() < 50 {
            tokio::task::yield_now().await;
        }
        for event in 0..3 {
            assert_eq!(probe.publish(event), 50);
            let mut seen = std::collections::BTreeSet::new();
            for _ in 0..50 {
                let Received::Json(message) = conn.recv().await else {
                    panic!()
                };
                let message = message.as_object().unwrap();
                assert_eq!(
                    message.get("payload").unwrap().to_json_string(),
                    format!(r#"{{"data":{{"feed":{event}}}}}"#)
                );
                seen.insert(message.get("id").unwrap().as_str().unwrap().to_owned());
            }
            assert_eq!(seen.len(), 50);
        }
        for i in 0..50 {
            conn.complete(&format!("f{i}"));
        }
        settle(&probe).await;
        conn.sync().await;
    }

    #[tokio::test(start_paused = true)]
    async fn operations_past_the_limit_are_refused_with_an_error() {
        let (ws, probe) = ws();
        let ws = ws.max_operations(2);
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("1", "subscription { feed }");
        conn.subscribe("2", "subscription { feed }");
        conn.subscribe("3", "subscription { feed }");
        conn.expect(r#"{"id":"3","type":"error","payload":[{"message":"Too many operations on this connection (the limit is 2)"}]}"#)
            .await;
        conn.complete("1");
        settle_to(&probe, 1).await;
        conn.subscribe("3", "{ hello }");
        conn.expect(&next("3", r#"{"data":{"hello":"world"}}"#))
            .await;
    }

    async fn settle_to(probe: &Probe, live: usize) {
        for _ in 0..1000 {
            if probe.live() == live {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{} sources alive, expected {live}", probe.live());
    }

    #[tokio::test(start_paused = true)]
    async fn operation_hook_adds_data_or_refuses_one_operation() {
        let (server, _) = server();
        let ws = GraphQLWs::new(server).on_operation(|parts, request| {
            if request.query.contains("hello") {
                return Err(vec![GraphQLError::new("no hellos")]);
            }
            let user = parts.headers["x-user"].to_str().unwrap().to_owned();
            Ok(request.data(User(user)))
        });
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("1", "{ hello }");
        conn.expect(r#"{"id":"1","type":"error","payload":[{"message":"no hellos"}]}"#)
            .await;
        conn.subscribe("2", "{ me }");
        conn.expect(&next("2", r#"{"data":{"me":"header-user"}}"#))
            .await;
        conn.expect(&complete("2")).await;
    }
}

mod cancellation {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn client_complete_drops_the_stream_and_its_source() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("f", "subscription { feed }");
        conn.sync().await;
        while probe.feeds() == 0 {
            tokio::task::yield_now().await;
        }
        probe.publish(1);
        conn.expect(&next("f", r#"{"data":{"feed":1}}"#)).await;
        assert_eq!(probe.live(), 1);
        conn.complete("f");
        settle(&probe).await;
        assert_eq!(probe.publish(2), 0, "the source is gone");
        conn.sync().await;
        // A complete for an unknown or finished id is ignored.
        conn.complete("f");
        conn.complete("never");
        conn.sync().await;
    }

    /// PROTOCOL.md "Complete": no further events for the operation once the
    /// server handled the client's `complete`, even one already produced
    /// and waiting for the socket.
    #[tokio::test(start_paused = true)]
    async fn no_next_after_the_client_complete_even_if_one_was_queued() {
        let (ws, probe) = ws();
        // Room for one unread message: the ack fills it until read.
        let conn = connect_with(&ws, 1);
        conn.init().await;
        conn.subscribe("f", "subscription { forever }");
        // The first `next` fills the socket; the source is not pulled further
        // while the socket is full (zero ahead-of-socket buffering).
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(conn.client.unread(), 1);
        assert_eq!(probe.pulled(), 1, "one written, none buffered ahead");
        conn.complete("f");
        settle(&probe).await;
        conn.expect(&next("f", r#"{"data":{"forever":0}}"#)).await;
        // No further `next` is produced or sent after `complete`.
        conn.sync().await;
        assert_eq!(probe.pulled(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_abrupt_disconnect_releases_every_operation() {
        let (ws, probe) = ws();
        let mut conn = connect(&ws);
        conn.init().await;
        for i in 0..10 {
            conn.subscribe(&i.to_string(), "subscription { feed }");
        }
        conn.subscribe("x", "subscription { forever }");
        conn.sync().await;
        while probe.live() < 11 {
            tokio::task::yield_now().await;
        }
        conn.client.hang_up();
        (&mut conn.task).await.unwrap();
        settle(&probe).await;
        assert_eq!(probe.feeds(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_connection_task_releases_every_operation() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("a", "subscription { feed }");
        conn.sync().await;
        while probe.live() < 1 {
            tokio::task::yield_now().await;
        }
        conn.task.abort();
        settle(&probe).await;
    }

    #[tokio::test(start_paused = true)]
    async fn graceful_shutdown_closes_with_1001() {
        let (server, probe) = server();
        let shutdown = Shutdown::new();
        let ws = GraphQLWs::new(server).shutdown(shutdown.clone());
        let a = connect(&ws);
        let b = connect(&ws);
        a.init().await;
        a.subscribe("f", "subscription { feed }");
        a.sync().await;
        while probe.live() < 1 {
            tokio::task::yield_now().await;
        }
        shutdown.trigger();
        assert!(shutdown.is_triggered());
        a.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
        b.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
        settle(&probe).await;
        // New connections close at once.
        let c = connect(&ws);
        c.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_trigger_and_wait_drains_ws_connections() {
        let (server, probe) = server();
        let shutdown = Shutdown::new();
        let ws = GraphQLWs::new(server).shutdown(shutdown.clone());

        let a = connect(&ws);
        let b = connect(&ws);
        a.init().await;
        a.subscribe("f", "subscription { feed }");
        a.sync().await;
        while probe.live() < 1 {
            tokio::task::yield_now().await;
        }
        assert_eq!(shutdown.active_streams(), 2);
        assert!(!shutdown.is_drained());

        let drain_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                shutdown.trigger_and_wait().await;
            }
        });
        while !shutdown.is_triggered() {
            tokio::task::yield_now().await;
        }

        // Both connections flush 1001 Going Away and finish cleanly.
        a.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
        b.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
        a.task.await.unwrap();
        b.task.await.unwrap();

        drain_task.await.unwrap();
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        settle(&probe).await;

        // Post-trigger connection closes immediately and leaves shutdown drained.
        let c = connect(&ws);
        assert_eq!(shutdown.active_streams(), 0);
        assert!(shutdown.is_drained());
        c.expect_close(close_code::GOING_AWAY, "Server shutting down")
            .await;
        c.task.await.unwrap();
        assert!(shutdown.is_drained());
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_close_frame_ends_the_connection() {
        let (ws, probe) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("f", "subscription { forever }");
        conn.client.send(Message::Close(None));
        conn.task.await.unwrap();
        settle(&probe).await;
    }
}

mod backpressure {
    use super::*;

    /// A client that does not read: the server pulls only what the socket
    /// accepts, and no more.
    #[tokio::test(start_paused = true)]
    async fn a_slow_client_stops_the_source() {
        let (ws, probe) = ws();
        let conn = connect_with(&ws, 8);
        conn.init().await;
        conn.subscribe("f", "subscription { forever }");
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(conn.client.unread(), 8);
        assert_eq!(probe.pulled(), 8, "8 in the socket, none buffered ahead");
        // Reading lets it go on, in order.
        for n in 0..20 {
            conn.expect(&next("f", &format!(r#"{{"data":{{"forever":{n}}}}}"#)))
                .await;
        }
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(probe.pulled(), 20 + 8);
    }

    /// A fast operation (`forever`) never starves another operation (`feed`)
    /// or control replies (`ping` -> `pong`).
    #[tokio::test(start_paused = true)]
    async fn fast_operation_does_not_starve_peers_or_control() {
        let (ws, probe) = ws();
        let conn = connect_with(&ws, 16);
        conn.init().await;
        conn.subscribe("fast", "subscription { forever }");
        conn.subscribe("slow", "subscription { feed }");
        // Drain until `feed` is registered (bounded by a few frames).
        while probe.feeds() < 1 {
            let _ = conn.recv().await;
        }
        assert_eq!(probe.publish(42), 1);
        conn.send(r#"{"type":"ping","payload":{"k":1}}"#);
        let mut saw_feed = false;
        let mut saw_pong = false;
        for _ in 0..64 {
            let msg = conn.recv().await.text();
            if msg == next("slow", r#"{"data":{"feed":42}}"#) {
                saw_feed = true;
            } else if msg == r#"{"type":"pong","payload":{"k":1}}"# {
                saw_pong = true;
            }
            if saw_feed && saw_pong {
                break;
            }
        }
        assert!(saw_feed, "feed operation was starved by forever");
        assert!(saw_pong, "pong control reply was starved by forever");
        conn.complete("fast");
        conn.complete("slow");
        settle(&probe).await;
    }

    /// With many operations, each holds at most one frame.
    #[tokio::test(start_paused = true)]
    async fn each_operation_holds_at_most_one_frame() {
        let (ws, probe) = ws();
        let conn = connect_with(&ws, 4);
        conn.init().await;
        for i in 0..20 {
            conn.subscribe(&i.to_string(), "subscription { forever }");
        }
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(conn.client.unread(), 4);
        // Each of the 20 operations pulled at most one event that is not
        // in the socket.
        assert!(probe.pulled() <= 4 + 20, "{}", probe.pulled());
    }

    /// A client flooding pings without reading does not grow a queue: the
    /// server stops reading.
    #[tokio::test(start_paused = true)]
    async fn ping_floods_are_not_buffered() {
        let (ws, _) = ws();
        let conn = connect_with(&ws, 2);
        conn.init().await;
        for _ in 0..1000 {
            conn.send(r#"{"type":"ping"}"#);
        }
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(conn.client.unread(), 2);
        for _ in 0..1000 {
            conn.expect(r#"{"type":"pong"}"#).await;
        }
    }
}

mod invalid_messages {
    use super::*;

    async fn closes_with_4400(text: &str, reason: &str) {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.init().await;
        conn.send(text);
        conn.expect_close(close_code::BAD_REQUEST, reason).await;
    }

    #[tokio::test(start_paused = true)]
    async fn close_with_4400_and_the_reason() {
        closes_with_4400(
            "nope",
            "Message is not valid JSON: invalid literal at byte 0",
        )
        .await;
        closes_with_4400("[]", "Message must be a JSON object").await;
        closes_with_4400("{}", "Message is missing the 'type' property").await;
        closes_with_4400(r#"{"type":"hello"}"#, "Invalid message 'type' property").await;
        closes_with_4400(
            r#"{"type":"next","id":"1","payload":{}}"#,
            "Unexpected message of type 'next' from a client",
        )
        .await;
        closes_with_4400(
            r#"{"type":"subscribe","id":"","payload":{"query":"{a}"}}"#,
            "Message 'id' property must not be empty",
        )
        .await;
        closes_with_4400(
            r#"{"type":"subscribe","id":"1","payload":{}}"#,
            "Subscribe message payload 'query' property must be a string",
        )
        .await;
        closes_with_4400(
            r#"{"type":"complete"}"#,
            "Message 'id' property must be a string",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn before_init_too() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.send(r#"{"type":"connection_init","payload":"x"}"#);
        conn.expect_close(
            close_code::BAD_REQUEST,
            "Message 'payload' property must be an object or null",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn binary_frames_are_read_as_text() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.client.send(Message::Binary(
            br#"{"type":"connection_init"}"#.to_vec().into(),
        ));
        conn.expect(r#"{"type":"connection_ack"}"#).await;
        conn.client.send(Message::Binary(
            br#"{"id":"1","type":"subscribe","payload":{"query":"{ hello }"}}"#
                .to_vec()
                .into(),
        ));
        conn.expect(&next("1", r#"{"data":{"hello":"world"}}"#))
            .await;
        conn.expect(&complete("1")).await;
        conn.client.send(Message::Binary(vec![0xff, 0xfe].into()));
        conn.expect_close(
            close_code::BAD_REQUEST,
            "Message is not valid JSON: invalid UTF-8 at byte 0",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn messages_over_the_limit_close_with_1009() {
        let (ws, probe) = ws();
        let ws = ws.max_message_size(100);
        let conn = connect(&ws);
        conn.init().await;
        conn.subscribe("ok", "subscription { feed }");
        conn.sync().await;
        conn.subscribe("big", &format!("{{ hello {} }}", " ".repeat(100)));
        conn.expect_close(close_code::MESSAGE_TOO_BIG, "Message too big")
            .await;
        settle(&probe).await;
    }

    #[tokio::test(start_paused = true)]
    async fn websocket_level_pings_are_left_to_the_socket() {
        let (ws, _) = ws();
        let conn = connect(&ws);
        conn.client.send(Message::Ping(vec![1].into()));
        conn.client.send(Message::Pong(vec![1].into()));
        conn.init().await;
    }
}

/// Regression tests for implicit-state / budget-yield / unpolled-signal bugs
/// (`spec/WsDriverPoll.tla`, W-3, W-4, W-5).
mod budget_and_signals {
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Waker};

    use artemis_server::stream::Stream;
    use tokio::sync::mpsc;

    use super::*;

    struct FlushState {
        flush_blocked: bool,
        sent: Vec<Message>,
        flush_waker: Option<Waker>,
    }

    /// In-memory socket whose `start_send` accepts frames into a buffer (like
    /// tungstenite's write buffer) while `poll_flush` can be held `Pending`
    /// (like a full TCP send buffer when the peer stops reading).
    struct BackpressuredFlushSocket {
        inbound: mpsc::UnboundedReceiver<Message>,
        state: Arc<Mutex<FlushState>>,
    }

    struct BackpressuredHandle {
        inbound: mpsc::UnboundedSender<Message>,
        state: Arc<Mutex<FlushState>>,
    }

    fn flush_socket(flush_blocked: bool) -> (BackpressuredFlushSocket, BackpressuredHandle) {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = Arc::new(Mutex::new(FlushState {
            flush_blocked,
            sent: Vec::new(),
            flush_waker: None,
        }));
        (
            BackpressuredFlushSocket {
                inbound: rx,
                state: Arc::clone(&state),
            },
            BackpressuredHandle { inbound: tx, state },
        )
    }

    impl BackpressuredHandle {
        fn send_text(&self, text: &str) {
            let _ = self.inbound.send(Message::Text(text.into()));
        }

        fn send(&self, message: Message) {
            let _ = self.inbound.send(message);
        }

        fn sent_count(&self) -> usize {
            self.state.lock().unwrap().sent.len()
        }
    }

    impl Stream for BackpressuredFlushSocket {
        type Item = Result<Message, Infallible>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.inbound.poll_recv(cx).map(|m| m.map(Ok))
        }
    }

    impl futures_util::Sink<Message> for BackpressuredFlushSocket {
        type Error = Infallible;

        fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Infallible> {
            self.state.lock().unwrap().sent.push(item);
            Ok(())
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            let mut state = self.state.lock().unwrap();
            if state.flush_blocked {
                state.flush_waker = Some(cx.waker().clone());
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            self.poll_flush(cx)
        }
    }

    /// W-3a (`ClosingEnds` / `ParkedCloseTimerArmed` in `Phase::Answering`):
    /// when `budget` (64) hits 0 on reading `Message::Close` while `poll_flush`
    /// is backpressured, `CloseState.timer` must still be polled/armed so the
    /// connection times out after `CLOSE_TIMEOUT` (5 s) instead of hanging.
    #[tokio::test(start_paused = true)]
    async fn answering_close_timeout_fires_at_budget_zero_with_pending_flush() {
        let (ws, _) = ws();
        let (socket, handle) = flush_socket(true);
        for _ in 0..63 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send(Message::Close(None));

        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move { ws.serve(upgrade_parts(), socket).await });

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("connection hung forever instead of hitting CLOSE_TIMEOUT")
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    /// W-3b (`ClosingEnds` / `ParkedCloseTimerArmed` in `Phase::Closing`):
    /// both when `budget` hits 0 writing the close frame (62 pongs + invalid ->
    /// write close frame -> flush pending) and when `budget` hits 0 reading the
    /// closing message with `needs_flush` already true, `CLOSE_TIMEOUT` must fire.
    #[tokio::test(start_paused = true)]
    async fn closing_close_timeout_fires_at_budget_zero_with_pending_flush() {
        // Variant 1: 62 benign reads + 1 invalid -> budget 1 -> write close frame -> budget 0 -> flush pending.
        let (ws1, _) = ws();
        let (socket, handle) = flush_socket(true);
        for _ in 0..62 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send_text("nope");

        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move { ws1.serve(upgrade_parts(), socket).await });

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("Closing (budget-0 on close write) hung forever instead of timing out")
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(5));

        // Variant 2: prior pending flush (`needs_flush == true`), then 63 pongs + 1 invalid -> budget 0.
        let (ws2, _) = ws();
        let (socket, handle) = flush_socket(true);
        handle.send_text(r#"{"type":"ping"}"#);
        let task = tokio::spawn(async move { ws2.serve(upgrade_parts(), socket).await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.sent_count(), 1, "pong written, flush still pending");

        let started = tokio::time::Instant::now();
        for _ in 0..63 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send_text("nope");

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("Closing (budget-0 on read with prior pending flush) hung forever")
            .unwrap();
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    /// W-4 (`HookStarts` / `ParkedHookArmed` in `Phase::Initialising`):
    /// when `budget` hits 0 after reading `connection_init` with an async hook
    /// while `poll_flush` is backpressured and `read_pending` is false (either
    /// because the read buffer drained or because `control` hit `CONTROL_LIMIT`),
    /// the async hook must still be polled immediately (and if it rejects, the
    /// resulting close timer must also be armed).
    #[tokio::test(start_paused = true)]
    async fn async_init_hook_runs_at_budget_zero_with_pending_flush() {
        // Variant 1: 1 ping + 61 pongs + connection_init (63 reads -> poll_next Pending ->
        // readable=false; poll_write writes pong -> budget=0 -> poll_flush Pending).
        let polled = Arc::new(AtomicBool::new(false));
        let polled_hook = Arc::clone(&polled);
        let (srv, _) = server();
        let ws = GraphQLWs::new(srv).on_connection_init(move |_| {
            let polled_hook = Arc::clone(&polled_hook);
            async move {
                polled_hook.store(true, Ordering::SeqCst);
                Err(ConnectionRejection::new("denied"))
            }
        });

        let (socket, handle) = flush_socket(true);
        handle.send_text(r#"{"type":"ping"}"#);
        for _ in 0..61 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send_text(r#"{"type":"connection_init"}"#);

        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move { ws.serve(upgrade_parts(), socket).await });

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("async init hook was never polled at budget 0 with pending flush")
            .unwrap();
        assert!(
            polled.load(Ordering::SeqCst),
            "async init hook must be polled"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(5));

        // Variant 2: prior pending flush, then 47 pongs + connection_init + 16 pings
        // (budget=0, control.len() == CONTROL_LIMIT == 16 -> read_pending == false).
        let polled = Arc::new(AtomicBool::new(false));
        let polled_hook = Arc::clone(&polled);
        let (srv, _) = server();
        let ws = GraphQLWs::new(srv).on_connection_init(move |_| {
            let polled_hook = Arc::clone(&polled_hook);
            async move {
                polled_hook.store(true, Ordering::SeqCst);
                Err(ConnectionRejection::new("denied"))
            }
        });

        let (socket, handle) = flush_socket(true);
        handle.send_text(r#"{"type":"ping"}"#);
        let task = tokio::spawn(async move { ws.serve(upgrade_parts(), socket).await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.sent_count(), 1);

        let started = tokio::time::Instant::now();
        for _ in 0..47 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send_text(r#"{"type":"connection_init"}"#);
        for _ in 0..16 {
            handle.send_text(r#"{"type":"ping"}"#);
        }

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("async init hook was never polled when control hit CONTROL_LIMIT at budget 0")
            .unwrap();
        assert!(
            polled.load(Ordering::SeqCst),
            "async init hook must be polled"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }

    /// W-5 (`KeepAliveArmed` / `ParkedKeepAliveArmed` in `Phase::Ready`):
    /// when `budget` hits 0 after sync `connection_init` + writing `connection_ack`
    /// with `poll_flush` pending and `read_pending` false, the keep-alive interval
    /// must still be armed so the first keep-alive ping fires on schedule.
    #[tokio::test(start_paused = true)]
    async fn keep_alive_is_armed_at_budget_zero_with_pending_flush() {
        let (ws, _) = ws();
        let ws = ws.keep_alive(Some(Duration::from_secs(1)));
        let (socket, handle) = flush_socket(true);
        for _ in 0..62 {
            handle.send_text(r#"{"type":"pong"}"#);
        }
        handle.send_text(r#"{"type":"connection_init"}"#);

        let task = tokio::spawn(async move { ws.serve(upgrade_parts(), socket).await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            handle.sent_count(),
            1,
            "connection_ack written, flush pending"
        );

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            handle.sent_count(),
            2,
            "keep-alive timer should have fired and sent a ping while flush remained pending"
        );
        task.abort();
    }
}
