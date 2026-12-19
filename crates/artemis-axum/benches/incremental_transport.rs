//! Per-payload transport throughput for incremental delivery (`@defer` /
//! `@stream`) over `multipart/mixed`, GraphQL over SSE, and
//! `graphql-transport-ws`, against pulling the same payloads straight from
//! `Server::execute_incremental`.
//!
//! In-process numbers isolate transport framing and scheduling; loopback
//! numbers include TCP/HTTP/WS framing and are indicative only.
//!
//! Run with:
//! `cargo bench -p artemis-axum --features ws --bench incremental_transport`

mod stream;
mod support;

use std::hint::black_box;
use std::time::{Duration, Instant};

use artemis_axum::GraphQL;
use artemis_axum::ws::GraphQLWs;
use artemis_server::Server;
use http_body_util::{BodyExt, Full};
use stream::{
    http_client, is_complete, serve_loopback, sse_all, sse_loopback, sse_open, subscribe,
    ws_connect, ws_loopback, ws_loopback_frame, ws_loopback_send, ws_text,
};
use support::incremental::{direct_all, multipart_all, server};

const SMALL_N: i64 = 10_000;
const OBJECT_N: i64 = 2_000;

async fn multipart_loopback(
    client: &stream::HttpClient,
    addr: std::net::SocketAddr,
    query: &str,
) -> usize {
    let request = hyper::Request::post(format!("http://{addr}/graphql"))
        .header("content-type", "application/json")
        .header("accept", "multipart/mixed")
        .body(Full::new(bytes::Bytes::from(format!(
            r#"{{"query":"{query}"}}"#
        ))))
        .unwrap();
    let response = client.request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let mut bytes = 0usize;
    while let Some(frame) = body.frame().await {
        let frame = frame.expect("multipart loopback frame");
        if let Ok(data) = frame.into_data() {
            bytes += data.len();
            black_box(data);
        }
    }
    bytes
}

#[allow(clippy::cast_precision_loss)]
fn print_throughput(rows: &[(&str, usize, Duration)]) {
    println!(
        "{:<42} {:>10} {:>12} {:>14} {:>12}",
        "Workload", "Payloads", "Elapsed", "Payloads/s", "ns/payload"
    );
    println!("{}", "-".repeat(94));
    for (name, frames, elapsed) in rows {
        let secs = elapsed.as_secs_f64();
        println!(
            "{:<42} {:>10} {:>12} {:>14.0} {:>12.0}",
            name,
            frames,
            format!("{:.1} ms", secs * 1e3),
            *frames as f64 / secs,
            secs * 1e9 / *frames as f64
        );
    }
}

#[allow(clippy::cast_precision_loss)]
fn print_breakdown(rows: &[(&str, usize, Duration)]) {
    let ns = |i: usize| rows[i].2.as_secs_f64() * 1e9 / rows[i].1 as f64;
    let pull = ns(0);
    let json = ns(1);
    let mp_in = ns(2);
    let sse_in = ns(3);
    let ws_in = ns(4);
    println!(
        "\n  in-process breakdown (ns/payload): execute {pull:.0} | +JSON {:.0} | Multipart +transport {:.0} | SSE +transport {:.0} | WS +transport {:.0}",
        json - pull,
        mp_in - json,
        sse_in - json,
        ws_in - json,
    );
}

async fn run_workload(
    server: &Server,
    http: &GraphQL,
    ws: &GraphQLWs,
    addr: std::net::SocketAddr,
    title: &str,
    query: &str,
) {
    let mut rows = Vec::new();

    let t = Instant::now();
    let expected = direct_all(server, query, false).await;
    rows.push(("Server::execute_incremental (pull)", expected, t.elapsed()));

    let t = Instant::now();
    let n = direct_all(server, query, true).await;
    assert_eq!(n, expected);
    rows.push(("Server::execute_incremental (pull + JSON)", n, t.elapsed()));

    let t = Instant::now();
    let n = multipart_all(http, query).await;
    assert_eq!(n, expected);
    rows.push(("Multipart in process", n, t.elapsed()));

    let t = Instant::now();
    let n = sse_all(http, query).await;
    assert_eq!(n, expected);
    rows.push(("SSE in process", n, t.elapsed()));

    let client = ws_connect(ws, 64).await;
    let t = Instant::now();
    client.send_text(&subscribe("1", query));
    let mut n = 0;
    loop {
        let frame = ws_text(&client).await;
        if is_complete(frame.to_text().unwrap()) {
            break;
        }
        n += 1;
    }
    assert_eq!(n, expected);
    rows.push(("WebSocket in process", n, t.elapsed()));

    // Loopback runs (indicative only).
    let client_http = http_client();
    let t = Instant::now();
    black_box(multipart_loopback(&client_http, addr, query).await);
    rows.push(("Multipart loopback (indicative)", expected, t.elapsed()));

    let t = Instant::now();
    let mut sse = sse_loopback(&client_http, addr, query).await;
    let mut n = 0;
    while let Some(event) = sse.event().await {
        if !event.starts_with(b"event: complete") {
            n += 1;
        }
    }
    assert_eq!(n, expected);
    rows.push(("SSE loopback (indicative)", n, t.elapsed()));

    let mut client = ws_loopback(addr).await;
    let t = Instant::now();
    ws_loopback_send(&mut client, &subscribe("1", query)).await;
    let mut n = 0;
    while !is_complete(&ws_loopback_frame(&mut client).await) {
        n += 1;
    }
    assert_eq!(n, expected);
    rows.push(("WebSocket loopback (indicative)", n, t.elapsed()));

    println!("\n== Incremental transport throughput: {title}\n");
    print_throughput(&rows);
    print_breakdown(&rows);
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let server = server();
        let ws = GraphQLWs::new(server.clone()).max_operations(1_000);
        let http = GraphQL::new(server.clone()).sse_keep_alive(None);
        let addr = serve_loopback(server.clone(), 1_000).await;

        // Warm up.
        let warm = "{ numbers(n: 500) @stream(initialCount: 0) }";
        direct_all(&server, warm, true).await;
        multipart_all(&http, warm).await;
        let mut sse = sse_open(&http, warm).await;
        while sse.event().await.is_some() {}

        let small = format!("{{ numbers(n: {SMALL_N}) @stream(initialCount: 0) }}");
        run_workload(&server, &http, &ws, addr, &small, &small).await;

        let objects = format!("{{ items(n: {OBJECT_N}) @stream(initialCount: 0) {{ id name }} }}");
        run_workload(&server, &http, &ws, addr, &objects, &objects).await;
    });
}
