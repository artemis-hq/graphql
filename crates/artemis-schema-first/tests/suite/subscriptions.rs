//! `#[subscription]`: sync and async setup, `&self`, every parameter role a
//! subscribe resolver takes, `Result` error mapping at setup and per event,
//! the free-function form, all checked against the SDL at compile time
//! (`tests/fixtures/subscriptions.graphql`) and executed through
//! `Server::subscribe`.

#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unnecessary_wraps
)]

use std::fmt;
use std::sync::Arc;

use artemis_schema_first::{resolvers, subscription};
use artemis_server::stream::{Iter, Stream, iter};
use artemis_server::{Ctx, Error, Request, Server};

/// Request data: who is asking.
struct User(String);

/// Application data: the countdown's step.
struct Step(usize);

#[derive(Debug)]
struct Refused(&'static str);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Refused {}

struct Subscriptions {
    words: Vec<&'static str>,
}

#[resolvers(schema = "tests/fixtures/subscriptions.graphql")]
impl Subscriptions {
    #[query]
    fn hello() -> Option<String> {
        None
    }

    /// Sync setup, a stream of plain values.
    #[subscription]
    fn ticks() -> impl Stream<Item = i32> + Send + 'static {
        iter(0..3)
    }

    /// Async setup reading data; `Result` items end the stream on error.
    #[subscription]
    async fn countdown(
        from: i32,
        #[data] step: Arc<Step>,
    ) -> Result<impl Stream<Item = Result<i32, Refused>> + Send + 'static, Refused> {
        if from < 0 {
            return Err(Refused("negative"));
        }
        let step = step.0;
        Ok(iter(
            (0..=from)
                .rev()
                .step_by(step)
                .map(|n| if n == 1 { Err(Refused("one")) } else { Ok(n) }),
        ))
    }

    /// `&self`, an optional argument and the context; refused with an
    /// `artemis_server::Error`.
    #[subscription]
    fn words(
        &self,
        prefix: Option<String>,
        ctx: &Ctx<'_>,
    ) -> Result<Iter<std::vec::IntoIter<String>>, Error> {
        let prefix = prefix.unwrap_or_default();
        if prefix == "no" {
            return Err(Error::new("no words").with_code("REFUSED"));
        }
        let _ = ctx.arg::<Option<String>>("prefix")?;
        let words: Vec<String> = self.words.iter().map(|w| format!("{prefix}{w}")).collect();
        Ok(iter(words))
    }

    /// Request data in a subscription (by reference, sync: `use<>` keeps the
    /// stream from capturing the borrow).
    #[subscription]
    fn me(
        #[data] user: Option<&User>,
    ) -> impl Stream<Item = Option<String>> + Send + 'static + use<> {
        iter([user.map(|u| u.0.clone())])
    }
}

/// The free-function form, renamed, async, with a named stream type.
#[subscription("guarded", schema = "tests/fixtures/subscriptions.graphql")]
async fn guarded_numbers(
    #[arg("token")] secret: String,
) -> Result<Iter<std::ops::Range<i32>>, Refused> {
    if secret == "open" {
        Ok(iter(5..7))
    } else {
        Err(Refused("bad token"))
    }
}

fn server() -> Server {
    Server::builder()
        .sdl(include_str!("../fixtures/subscriptions.graphql"))
        .app_data(Step(2))
        .register(Subscriptions {
            words: vec!["a", "b"],
        })
        .register(register_guarded_numbers)
        .build()
        .expect("valid server")
}

/// Every response of a subscription, as JSON; a request error as `Err`.
fn events(server: &Server, request: Request) -> Result<Vec<String>, String> {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let mut stream = server
                .subscribe(request)
                .await
                .map_err(|e| e.to_json_string())?;
            let mut out = Vec::new();
            while let Some(response) = stream.next().await {
                out.push(response.to_json_string());
            }
            Ok(out)
        })
}

fn subscribe(server: &Server, query: &str) -> Result<Vec<String>, String> {
    events(server, Request::new(query))
}

#[test]
fn sync_setup_streams_each_value() {
    assert_eq!(
        subscribe(&server(), "subscription { ticks }").unwrap(),
        [
            r#"{"data":{"ticks":0}}"#,
            r#"{"data":{"ticks":1}}"#,
            r#"{"data":{"ticks":2}}"#
        ]
    );
}

#[test]
fn async_setup_with_data_and_an_error_item() {
    // 4, 2 with step 2 from app data; from 3: 3, then 1 is an error item
    // that ends the subscription.
    assert_eq!(
        subscribe(&server(), "subscription { countdown(from: 4) }").unwrap(),
        [
            r#"{"data":{"countdown":4}}"#,
            r#"{"data":{"countdown":2}}"#,
            r#"{"data":{"countdown":0}}"#
        ]
    );
    let got = subscribe(&server(), "subscription { countdown(from: 3) }").unwrap();
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0], r#"{"data":{"countdown":3}}"#);
    // A foreign error goes through the server's error mapping (masked).
    assert!(got[1].contains("INTERNAL_SERVER_ERROR"), "{}", got[1]);
    assert!(!got[1].contains(r#""data""#), "{}", got[1]);
}

#[test]
fn setup_errors_are_request_errors() {
    let err = subscribe(&server(), "subscription { countdown(from: -1) }").unwrap_err();
    assert!(err.contains("INTERNAL_SERVER_ERROR"), "{err}");
    assert!(!err.contains(r#""data""#), "{err}");
    let err = subscribe(&server(), r#"subscription { words(prefix: "no") }"#).unwrap_err();
    assert!(err.contains(r#""code":"REFUSED""#), "{err}");
    let err = subscribe(&server(), r#"subscription { guarded(token: "x") }"#).unwrap_err();
    assert!(err.contains("INTERNAL_SERVER_ERROR"), "{err}");
}

#[test]
fn self_arguments_and_context() {
    assert_eq!(
        subscribe(&server(), r#"subscription { words(prefix: "x-") }"#).unwrap(),
        [r#"{"data":{"words":"x-a"}}"#, r#"{"data":{"words":"x-b"}}"#]
    );
    assert_eq!(
        subscribe(&server(), "subscription { words }").unwrap(),
        [r#"{"data":{"words":"a"}}"#, r#"{"data":{"words":"b"}}"#]
    );
}

#[test]
fn request_data() {
    let request = Request::new("subscription { me }").data(User("ada".into()));
    assert_eq!(
        events(&server(), request).unwrap(),
        [r#"{"data":{"me":"ada"}}"#]
    );
    assert_eq!(
        subscribe(&server(), "subscription { me }").unwrap(),
        [r#"{"data":{"me":null}}"#]
    );
}

#[test]
fn free_function_renamed() {
    assert_eq!(
        subscribe(&server(), r#"subscription { guarded(token: "open") }"#).unwrap(),
        [r#"{"data":{"guarded":5}}"#, r#"{"data":{"guarded":6}}"#]
    );
}
