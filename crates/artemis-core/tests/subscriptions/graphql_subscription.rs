//! Subscription tests ported from `graphql-js`:
//! `src/execution/__tests__/subscribe-test.ts` (the email-inbox schema and
//! its initialization and publish phases) and
//! `src/validation/__tests__/SingleFieldSubscriptionsRule-test.ts`.
//!
//! Differences from graphql-js, by design:
//!
//! - **The event is the root field's value.** graphql-js resolves a root
//!   subscription field without `resolve` with its default field resolver
//!   on the event (so its tests publish `{ importantEmail: { .. } }`);
//!   Artemis follows graphql-java/DGS, where the source stream yields the
//!   field values themselves (so these tests publish `{ email, inbox }`). A
//!   field resolver registered on the root field maps each event instead,
//!   like graphql-js' `resolve`.
//! - **A source stream error is a final response.** graphql-js rejects the
//!   iterator's `next()` with the error; a Rust `Stream` of responses has no
//!   rejection, so the response stream yields one last response carrying
//!   the error (no `data`, path of the root field) and completes.
//! - Cases about JavaScript values that the type system rules out
//!   (`subscribe` returning a non-iterable, throwing a non-error value,
//!   sync vs async iterables, missing required `schema`/`document`
//!   arguments) have no Rust counterpart and are not ported.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::support;
use super::support::PubSub;
use super::support::subscribe;
use artemis_core::{
    EventContext, EventScope, ExecutionRequest, ExecutionResponse, FieldError, RequestData,
    ResolverRegistry, ResponseStream, Schema, SchemaBuilder, Value, subscription,
    validate_with_source,
};

// ---------------------------------------------------------------------------
// subscribe-test.ts: the email schema
// ---------------------------------------------------------------------------

const EMAIL_SDL: &str = r"
    type Email { from: String subject: String message: String unread: Boolean }
    type Inbox { total: Int unread: Int emails: [Email] }
    type Query { inbox: Inbox }
    type EmailEvent { email: Email inbox: Inbox }
    type Subscription { importantEmail(priority: Int): EmailEvent }
";

const EMAIL_QUERY: &str = "subscription ($priority: Int = 0) { importantEmail(priority: $priority) { email { from subject } inbox { unread total } } }";

/// The inbox all email tests start with.
fn inbox(emails: &[(&str, &str, bool)]) -> Value {
    let list: Vec<Value> = emails
        .iter()
        .map(|(from, subject, unread)| {
            Value::object([
                ("from", Value::from(*from)),
                ("subject", Value::from(*subject)),
                ("message", Value::from("Hello World")),
                ("unread", Value::Boolean(*unread)),
            ])
        })
        .collect();
    let unread = i64::try_from(emails.iter().filter(|e| e.2).count()).unwrap();
    Value::object([
        ("total", Value::Int(i64::try_from(list.len()).unwrap())),
        ("unread", Value::Int(unread)),
        ("emails", Value::List(list)),
    ])
}

fn email_event(from: &str, subject: &str, inbox: &Value) -> Value {
    Value::object([
        (
            "email",
            Value::object([
                ("from", Value::from(from)),
                ("subject", Value::from(subject)),
                ("message", Value::from("Tests are good")),
                ("unread", Value::Boolean(true)),
            ]),
        ),
        ("inbox", inbox.clone()),
    ])
}

fn email_schema(pubsub: &PubSub) -> Schema {
    let pubsub = pubsub.clone();
    SchemaBuilder::new()
        .add_sdl(EMAIL_SDL)
        .sync_subscription("Subscription", "importantEmail", move |_ctx| {
            Ok(pubsub.subscribe())
        })
        .build()
        .expect("email schema")
}

async fn create_subscription<'s>(schema: &'s Schema, query: &str) -> ResponseStream<'s> {
    subscribe(schema, ExecutionRequest::new(query))
        .await
        .expect("subscription starts")
}

fn json(response: &ExecutionResponse) -> String {
    response.to_json_string()
}

const ALICE: &str = r#"{"data":{"importantEmail":{"email":{"from":"yuzhi@graphql.org","subject":"Alright"},"inbox":{"unread":1,"total":2}}}}"#;

// ---------------------------------------------------------------------------
// Subscription Initialization Phase
// ---------------------------------------------------------------------------

#[tokio::test]
async fn accepts_multiple_subscription_fields_defined_in_schema() {
    let pubsub = PubSub::new();
    let ps = pubsub.clone();
    let schema = SchemaBuilder::new()
        .add_sdl(EMAIL_SDL)
        .add_sdl("extend type Subscription { notImportantEmail: EmailEvent }")
        .sync_subscription(
            "Subscription",
            "importantEmail",
            move |_| Ok(ps.subscribe()),
        )
        .sync_subscription("Subscription", "notImportantEmail", |_| {
            Ok(subscription::event_stream(subscription::iter(None)))
        })
        .build()
        .unwrap();
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;
    let inbox = inbox(&[("joe@graphql.org", "Hello", false)]);
    pubsub.publish(&email_event("yuzhi@graphql.org", "Alright", &inbox));
    let first = stream.next().await.unwrap();
    assert_eq!(
        json(&first),
        r#"{"data":{"importantEmail":{"email":{"from":"yuzhi@graphql.org","subject":"Alright"},"inbox":{"unread":0,"total":1}}}}"#
    );
}

#[tokio::test]
async fn accepts_type_definition_with_sync_subscribe_function() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { foo: String }")
        .sync_subscription("Subscription", "foo", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::from("FooValue"),
            )])))
        })
        .build()
        .unwrap();
    let mut stream = create_subscription(&schema, "subscription { foo }").await;
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"foo":"FooValue"}}"#
    );
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn accepts_type_definition_with_async_subscribe_function() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { foo: String }")
        .async_subscription("Subscription", "foo", |_| async {
            tokio::task::yield_now().await;
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::from("FooValue"),
            )])))
        })
        .build()
        .unwrap();
    let mut stream = create_subscription(&schema, "subscription { foo }").await;
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"foo":"FooValue"}}"#
    );
    assert!(stream.next().await.is_none());
}

/// graphql-js "uses a custom default subscribeFieldResolver": here the
/// request's resolver registry overrides the schema's subscribe resolver.
#[tokio::test]
async fn uses_the_request_resolver_registry_for_subscribe() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { foo: String }")
        .sync_subscription("Subscription", "foo", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::from("schema"),
            )])))
        })
        .build()
        .unwrap();
    let mut overrides = ResolverRegistry::new();
    overrides.register_sync_subscription("Subscription", "foo", |_| {
        Ok(subscription::event_stream(subscription::iter([Ok(
            Value::from("request"),
        )])))
    });
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { foo }").resolvers(Arc::new(overrides)),
    )
    .await
    .unwrap();
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"foo":"request"}}"#
    );
}

#[tokio::test]
async fn should_only_resolve_the_first_field_of_invalid_multi_field() {
    let did_resolve_foo = Arc::new(AtomicBool::new(false));
    let did_resolve_bar = Arc::new(AtomicBool::new(false));
    let (foo, bar) = (Arc::clone(&did_resolve_foo), Arc::clone(&did_resolve_bar));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { foo: String bar: String }")
        .sync_subscription("Subscription", "foo", move |_| {
            foo.store(true, Ordering::SeqCst);
            Ok(subscription::event_stream(subscription::iter(None)))
        })
        .sync_subscription("Subscription", "bar", move |_| {
            bar.store(true, Ordering::SeqCst);
            Ok(subscription::event_stream(subscription::iter(None)))
        })
        .build()
        .unwrap();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { foo bar }").validate(false),
    )
    .await
    .unwrap();
    assert!(did_resolve_foo.load(Ordering::SeqCst));
    assert!(!did_resolve_bar.load(Ordering::SeqCst));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn resolves_to_an_error_if_schema_does_not_support_subscriptions() {
    let schema = Schema::from_sdl("type Query { a: String }").unwrap();
    let err = subscribe(
        &schema,
        ExecutionRequest::new("subscription { unknownField }").validate(false),
    )
    .await
    .unwrap_err();
    assert!(err.data.is_none());
    assert_eq!(err.errors.len(), 1);
    assert!(
        err.errors[0].message.contains("not configured"),
        "{:?}",
        err.errors
    );
}

#[tokio::test]
async fn resolves_to_an_error_for_unknown_subscription_field() {
    let schema =
        Schema::from_sdl("type Query { a: String } type Subscription { foo: String }").unwrap();
    let err = subscribe(
        &schema,
        ExecutionRequest::new("subscription { unknownField }").validate(false),
    )
    .await
    .unwrap_err();
    assert_eq!(
        json(&err),
        r#"{"errors":[{"message":"The subscription field \"unknownField\" is not defined.","locations":[{"line":1,"column":16}]}]}"#
    );
}

#[tokio::test]
async fn resolves_to_an_error_for_subscription_resolver_errors() {
    const EXPECTED: &str = r#"{"errors":[{"message":"test error","locations":[{"line":1,"column":16}],"path":["foo"]}]}"#;

    // Returning an error from a sync subscribe function.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String } type Subscription { foo: String }")
        .sync_subscription("Subscription", "foo", |_| {
            Err(FieldError::new("test error"))
        })
        .build()
        .unwrap();
    let err = subscribe(&schema, ExecutionRequest::new("subscription { foo }"))
        .await
        .unwrap_err();
    assert_eq!(json(&err), EXPECTED);

    // Resolving to an error from an async subscribe function.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String } type Subscription { foo: String }")
        .async_subscription("Subscription", "foo", |_| async {
            tokio::task::yield_now().await;
            Err(FieldError::new("test error"))
        })
        .build()
        .unwrap();
    let err = subscribe(&schema, ExecutionRequest::new("subscription { foo }"))
        .await
        .unwrap_err();
    assert_eq!(json(&err), EXPECTED);
}

#[tokio::test]
async fn resolves_to_an_error_if_variables_were_wrong_type() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let err = subscribe(
        &schema,
        ExecutionRequest::new(EMAIL_QUERY).variable("priority", Value::from("meow")),
    )
    .await
    .unwrap_err();
    assert!(err.data.is_none());
    assert_eq!(err.errors.len(), 1);
    assert!(
        err.errors[0].message.contains("$priority"),
        "{:?}",
        err.errors
    );
    assert_eq!(err.errors[0].locations.len(), 1);
    assert_eq!(pubsub.subscribe_calls(), 0, "subscribe never ran");
}

// ---------------------------------------------------------------------------
// Subscription Publish Phase
// ---------------------------------------------------------------------------

#[tokio::test]
async fn produces_a_payload_for_multiple_subscribe_in_same_subscription() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut first = create_subscription(&schema, EMAIL_QUERY).await;
    let mut second = create_subscription(&schema, EMAIL_QUERY).await;
    let inbox = inbox(&[
        ("joe@graphql.org", "Hello", false),
        ("yuzhi@graphql.org", "Alright", true),
    ]);
    assert_eq!(
        pubsub.publish(&email_event("yuzhi@graphql.org", "Alright", &inbox)),
        2
    );
    assert_eq!(json(&first.next().await.unwrap()), ALICE);
    assert_eq!(json(&second.next().await.unwrap()), ALICE);
}

#[tokio::test]
async fn produces_a_payload_per_subscription_event() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;

    // Wait for the next subscription payload: nothing is ready yet.
    assert!(support::poll_once(&mut stream).is_pending());

    let mut emails = vec![("joe@graphql.org", "Hello", false)];
    emails.push(("yuzhi@graphql.org", "Alright", true));
    assert_eq!(
        pubsub.publish(&email_event(
            "yuzhi@graphql.org",
            "Alright",
            &inbox(&emails)
        )),
        1
    );
    assert_eq!(json(&stream.next().await.unwrap()), ALICE);

    // Another new email arrives, before the stream is polled.
    emails.push(("hyo@graphql.org", "Tools", true));
    assert_eq!(
        pubsub.publish(&email_event("hyo@graphql.org", "Tools", &inbox(&emails))),
        1
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"importantEmail":{"email":{"from":"hyo@graphql.org","subject":"Tools"},"inbox":{"unread":2,"total":3}}}}"#
    );

    // The client decides to disconnect: the source is released...
    stream.close();
    assert_eq!(pubsub.live(), 0);
    // ...and a new email triggers nothing.
    emails.push(("adam@graphql.org", "Important", true));
    assert_eq!(
        pubsub.publish(&email_event(
            "adam@graphql.org",
            "Important",
            &inbox(&emails)
        )),
        0
    );
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn produces_a_payload_when_there_are_multiple_events() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;
    let mut emails = vec![("joe@graphql.org", "Hello", false)];
    emails.push(("yuzhi@graphql.org", "Alright", true));
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Alright",
        &inbox(&emails),
    ));
    assert_eq!(json(&stream.next().await.unwrap()), ALICE);
    emails.push(("yuzhi@graphql.org", "Alright 2", true));
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Alright 2",
        &inbox(&emails),
    ));
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"importantEmail":{"email":{"from":"yuzhi@graphql.org","subject":"Alright 2"},"inbox":{"unread":2,"total":3}}}}"#
    );
}

#[tokio::test]
async fn should_not_trigger_when_subscription_is_already_done() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;
    let emails = [
        ("joe@graphql.org", "Hello", false),
        ("yuzhi@graphql.org", "Alright", true),
    ];
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Alright",
        &inbox(&emails),
    ));
    assert_eq!(json(&stream.next().await.unwrap()), ALICE);

    stream.close();
    assert!(stream.is_finished());
    assert_eq!(
        pubsub.publish(&email_event("hyo@graphql.org", "Tools", &inbox(&emails))),
        0
    );
    assert!(stream.next().await.is_none());
}

/// graphql-js "should not trigger when subscription is thrown": a consumer
/// giving up on the stream (by dropping it) releases the source the same way.
#[tokio::test]
async fn should_not_trigger_when_subscription_is_dropped() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;
    let emails = [
        ("joe@graphql.org", "Hello", false),
        ("yuzhi@graphql.org", "Alright", true),
    ];
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Alright",
        &inbox(&emails),
    ));
    assert_eq!(json(&stream.next().await.unwrap()), ALICE);
    drop(stream);
    assert_eq!(pubsub.live(), 0);
    assert_eq!(
        pubsub.publish(&email_event("hyo@graphql.org", "Tools", &inbox(&emails))),
        0
    );
}

#[tokio::test]
async fn event_order_is_correct_for_multiple_publishes() {
    let pubsub = PubSub::new();
    let schema = email_schema(&pubsub);
    let mut stream = create_subscription(&schema, EMAIL_QUERY).await;
    let mut emails = vec![("joe@graphql.org", "Hello", false)];
    emails.push(("yuzhi@graphql.org", "Message", true));
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Message",
        &inbox(&emails),
    ));
    emails.push(("yuzhi@graphql.org", "Message 2", true));
    pubsub.publish(&email_event(
        "yuzhi@graphql.org",
        "Message 2",
        &inbox(&emails),
    ));
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"importantEmail":{"email":{"from":"yuzhi@graphql.org","subject":"Message"},"inbox":{"unread":1,"total":2}}}}"#
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"importantEmail":{"email":{"from":"yuzhi@graphql.org","subject":"Message 2"},"inbox":{"unread":2,"total":3}}}}"#
    );
}

/// A `newMessage` schema with a `resolve` step (graphql-js
/// `emailSchemaWithResolvers`).
fn message_schema(
    subscribe: impl Fn() -> artemis_core::EventStream + Send + Sync + 'static,
    resolve: impl Fn(&Value) -> Result<Value, FieldError> + Send + Sync + 'static,
) -> Schema {
    SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { newMessage: String }")
        .sync_subscription("Subscription", "newMessage", move |_| Ok(subscribe()))
        .sync_resolver("Subscription", "newMessage", move |ctx| resolve(ctx.parent))
        .build()
        .unwrap()
}

#[tokio::test]
async fn should_handle_error_during_execution_of_source_event() {
    let schema = message_schema(
        || {
            subscription::event_stream(subscription::iter(
                ["Hello", "Goodbye", "Bonjour"].map(|m| Ok(Value::from(m))),
            ))
        },
        |message| {
            if message.as_str() == Some("Goodbye") {
                Err(FieldError::new("Never leave."))
            } else {
                Ok(message.clone())
            }
        },
    );
    let mut stream = create_subscription(&schema, "subscription { newMessage }").await;
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"newMessage":"Hello"}}"#
    );
    // An error in execution is presented as such.
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"errors":[{"message":"Never leave.","locations":[{"line":1,"column":16}],"path":["newMessage"]}],"data":{"newMessage":null}}"#
    );
    // However that does not close the response event stream.
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"newMessage":"Bonjour"}}"#
    );
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn should_pass_through_error_thrown_in_source_event_stream() {
    let schema = message_schema(
        || {
            subscription::event_stream(subscription::iter([
                Ok(Value::from("Hello")),
                Err(FieldError::new("test error")),
                Ok(Value::from("never delivered")),
            ]))
        },
        |message| Ok(message.clone()),
    );
    let mut stream = create_subscription(&schema, "subscription { newMessage }").await;
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"newMessage":"Hello"}}"#
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"errors":[{"message":"test error","locations":[{"line":1,"column":16}],"path":["newMessage"]}]}"#
    );
    assert!(stream.next().await.is_none());
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn should_resolve_graphql_error_from_source_event_stream() {
    // A structured error (with extensions) keeps them.
    let schema = message_schema(
        || {
            subscription::event_stream(subscription::iter([
                Ok(Value::from("Hello")),
                Err(FieldError::new("test error").with_extension("code", Value::from("E"))),
            ]))
        },
        |message| Ok(message.clone()),
    );
    let mut stream = create_subscription(&schema, "subscription { newMessage }").await;
    stream.next().await.unwrap();
    let last = stream.next().await.unwrap();
    assert!(last.data.is_none());
    assert_eq!(last.errors[0].message, "test error");
    assert_eq!(
        last.errors[0].extensions.get("code"),
        Some(&Value::from("E"))
    );
    assert!(stream.next().await.is_none());
}

/// graphql-js v17 "should produce a unique context per event via
/// perEventContextResolver": an [`EventScope`] gives each event's execution
/// its own context data.
#[tokio::test]
async fn should_produce_a_unique_context_per_event_via_event_scope() {
    struct Counter(AtomicUsize);
    #[derive(Debug)]
    struct EventNumber(usize);
    impl EventScope for Counter {
        fn event_context(&self, data: &RequestData) -> EventContext {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            EventContext {
                data: data.clone().with(EventNumber(n)),
                dispatcher: None,
            }
        }
    }
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { dummy: String } type Subscription { newMessage: String }")
        .sync_subscription("Subscription", "newMessage", |ctx| {
            assert!(
                ctx.data_opt::<EventNumber>().is_none(),
                "subscribe sees the request data"
            );
            Ok(subscription::event_stream(subscription::iter(
                ["a", "b"].map(|m| Ok(Value::from(m))),
            )))
        })
        .sync_resolver("Subscription", "newMessage", |ctx| {
            let n = ctx.data_opt::<EventNumber>().expect("per-event data").0;
            Ok(Value::from(format!("{}{n}", ctx.parent.as_str().unwrap())))
        })
        .build()
        .unwrap();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { newMessage }")
            .event_scope(Arc::new(Counter(AtomicUsize::new(0)))),
    )
    .await
    .unwrap();
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"newMessage":"a1"}}"#
    );
    assert_eq!(
        json(&stream.next().await.unwrap()),
        r#"{"data":{"newMessage":"b2"}}"#
    );
}

// ---------------------------------------------------------------------------
// SingleFieldSubscriptionsRule-test.ts
// ---------------------------------------------------------------------------

const RULE_SDL: &str = r"
    schema { query: QueryRoot subscription: SubscriptionRoot }
    type Message { body: String sender: String }
    type QueryRoot { dummy: String }
    type SubscriptionRoot {
        importantEmails: [String]
        notImportantEmails: [String]
        moreImportantEmails: [String]
        spamEmails: [String]
        deletedEmails: [String]
        newMessage: Message
    }
";

/// `(message, [(line, column)])` for every error.
fn rule_errors(sdl: &str, query: &str) -> Vec<(String, Vec<(usize, usize)>)> {
    let schema = Schema::from_sdl(sdl).unwrap();
    let doc = artemis_parser::parse(query).into_result().unwrap();
    validate_with_source(&schema, &doc, Some(query))
        .into_iter()
        .filter(|e| e.message.contains("top level"))
        .map(|e| {
            (
                e.message,
                e.locations.iter().map(|l| (l.line, l.column)).collect(),
            )
        })
        .collect()
}

fn expect_rule(query: &str, expected: &[(&str, &[(usize, usize)])]) {
    let got = rule_errors(RULE_SDL, query);
    let want: Vec<(String, Vec<(usize, usize)>)> = expected
        .iter()
        .map(|(m, l)| ((*m).to_owned(), l.to_vec()))
        .collect();
    assert_eq!(got, want, "for {query}");
}

#[test]
fn rule_valid_subscription() {
    expect_rule("subscription ImportantEmails { importantEmails }", &[]);
}

#[test]
fn rule_valid_subscription_with_fragment() {
    expect_rule(
        "subscription sub { ...newMessageFields }\nfragment newMessageFields on SubscriptionRoot { newMessage { body sender } }",
        &[],
    );
}

#[test]
fn rule_valid_subscription_with_fragment_and_field() {
    expect_rule(
        "subscription sub { newMessage { body } ...newMessageFields }\nfragment newMessageFields on SubscriptionRoot { newMessage { body sender } }",
        &[],
    );
}

#[test]
fn rule_fails_with_more_than_one_root_field() {
    expect_rule(
        "subscription ImportantEmails {\n  importantEmails\n  notImportantEmails\n}",
        &[(
            "Subscription \"ImportantEmails\" must select only one top level field.",
            &[(3, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_more_than_one_root_field_including_introspection() {
    expect_rule(
        "subscription ImportantEmails {\n  importantEmails\n  __typename\n}",
        &[
            (
                "Subscription \"ImportantEmails\" must select only one top level field.",
                &[(3, 3)],
            ),
            (
                "Subscription \"ImportantEmails\" must not select an introspection top level field.",
                &[(3, 3)],
            ),
        ],
    );
}

#[test]
fn rule_fails_with_more_than_one_root_field_including_aliased_introspection_via_fragment() {
    expect_rule(
        "subscription ImportantEmails {\n  importantEmails\n  ...Introspection\n}\nfragment Introspection on SubscriptionRoot {\n  typename: __typename\n}",
        &[
            (
                "Subscription \"ImportantEmails\" must select only one top level field.",
                &[(6, 3)],
            ),
            (
                "Subscription \"ImportantEmails\" must not select an introspection top level field.",
                &[(6, 3)],
            ),
        ],
    );
}

#[test]
fn rule_fails_with_many_more_than_one_root_field() {
    expect_rule(
        "subscription ImportantEmails {\n  importantEmails\n  notImportantEmails\n  spamEmails\n}",
        &[(
            "Subscription \"ImportantEmails\" must select only one top level field.",
            &[(3, 3), (4, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_many_more_than_one_root_field_via_fragments() {
    expect_rule(
        "subscription ImportantEmails {\n  importantEmails\n  ... {\n    more: moreImportantEmails\n  }\n  ...NotImportantEmails\n}\nfragment NotImportantEmails on SubscriptionRoot {\n  notImportantEmails\n  deleted: deletedEmails\n  ...SpamEmails\n}\nfragment SpamEmails on SubscriptionRoot {\n  spamEmails\n}",
        &[(
            "Subscription \"ImportantEmails\" must select only one top level field.",
            &[(4, 5), (9, 3), (10, 3), (14, 3)],
        )],
    );
}

#[test]
fn rule_does_not_infinite_loop_on_recursive_fragments() {
    expect_rule(
        "subscription NoInfiniteLoop {\n  ...A\n}\nfragment A on SubscriptionRoot {\n  ...A\n}",
        &[],
    );
}

#[test]
fn rule_fails_with_many_more_than_one_root_field_via_fragments_anonymous() {
    expect_rule(
        "subscription {\n  importantEmails\n  ... {\n    more: moreImportantEmails\n    ...NotImportantEmails\n  }\n  ...NotImportantEmails\n}\nfragment NotImportantEmails on SubscriptionRoot {\n  notImportantEmails\n  deleted: deletedEmails\n  ... {\n    ... {\n      archivedEmails\n    }\n  }\n  ...SpamEmails\n}\nfragment SpamEmails on SubscriptionRoot {\n  spamEmails\n  ...NonExistentFragment\n}",
        &[(
            "Anonymous Subscription must select only one top level field.",
            &[(4, 5), (10, 3), (11, 3), (14, 7), (20, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_more_than_one_root_field_in_anonymous_subscriptions() {
    expect_rule(
        "subscription {\n  importantEmails\n  notImportantEmails\n}",
        &[(
            "Anonymous Subscription must select only one top level field.",
            &[(3, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_introspection_field() {
    expect_rule(
        "subscription ImportantEmails {\n  __typename\n}",
        &[(
            "Subscription \"ImportantEmails\" must not select an introspection top level field.",
            &[(2, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_introspection_field_in_anonymous_subscription() {
    expect_rule(
        "subscription {\n  __typename\n}",
        &[(
            "Anonymous Subscription must not select an introspection top level field.",
            &[(2, 3)],
        )],
    );
}

#[test]
fn rule_fails_with_skip_or_include_directive() {
    expect_rule(
        "subscription RequiredRuleOnSubscription($shouldInclude: Boolean) {\n  importantEmails @include(if: $shouldInclude)\n}",
        &[(
            "Subscription \"RequiredRuleOnSubscription\" must not use `@skip` or `@include` directives in the top level selection.",
            &[(2, 19)],
        )],
    );
    expect_rule(
        "subscription SkipOnFragment {\n  ...F @skip(if: true)\n}\nfragment F on SubscriptionRoot { importantEmails }",
        &[(
            "Subscription \"SkipOnFragment\" must not use `@skip` or `@include` directives in the top level selection.",
            &[(2, 8)],
        )],
    );
    // Below the root field they are fine.
    expect_rule(
        "subscription Nested($b: Boolean!) {\n  newMessage { body @include(if: $b) }\n}",
        &[],
    );
}

#[test]
fn rule_skips_if_not_subscription_type() {
    let got = rule_errors(
        "type Query { dummy: String }",
        "subscription {\n  __typename\n}",
    );
    assert!(got.is_empty(), "{got:?}");
}
