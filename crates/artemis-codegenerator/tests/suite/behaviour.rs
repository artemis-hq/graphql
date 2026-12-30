//! Behaviour of generated code, executed through `artemis-server`: the
//! checked-in `behaviour` and `federation` snapshots, implemented here.
//! Interfaces and unions resolve to their concrete types, input defaults
//! and `@oneOf` inputs convert, recursive and nested-list types round-trip,
//! keyword names work, and entities resolve by every key form.

#![allow(clippy::unused_async_trait_impl)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use artemis_server::stream::{Stream, iter};
use artemis_server::{
    Ctx, EntityCtx, Error, FromValue, IntoValue, Representation, Request, Server, StreamItem, Value,
};

use crate::snapshots_compile::{behaviour, conversion_errors, federation};

use behaviour::{
    Choice, EchoInput, EchoOutput, Kind, MutationRenameArgs, Named, Node, Person, PersonPostsArgs,
    QueryEchoArgs, QueryKindArgs, QueryMatrixArgs, QueryNumbersArgs, QueryPickArgs, QueryRawArgs,
    QuerySearchArgs, QueryTreeArgs, QueryTypeArgs, Robot, SearchResult, SubscriptionGreetingsArgs,
    SubscriptionPersonArgs, Tree,
};

fn run(server: &Server, request: Request) -> String {
    crate::block_on(server.execute(request)).to_json_string()
}

fn query(server: &Server, query: &str) -> String {
    run(server, Request::new(query))
}

// ---------------------------------------------------------------------------
// The behaviour schema
// ---------------------------------------------------------------------------

struct App {
    /// How often `Person.friend` was called.
    friend_calls: Arc<AtomicUsize>,
}

fn ada() -> Person {
    Person {
        id: "p1".into(),
        name: "Ada".into(),
        greeting: "Hello, Ada".into(),
    }
}

fn r2() -> Robot {
    Robot {
        id: "r1".into(),
        model: "R2".into(),
    }
}

fn echo(input: EchoInput) -> EchoOutput {
    EchoOutput {
        count: input.count.unwrap_or(-1),
        ratio: input.ratio,
        tags: input.tags,
        kind: input.kind.unwrap_or(Kind::Type),
        nested: input.child.map(|child| Box::new(echo(*child))),
    }
}

fn describe(choice: &Choice) -> String {
    match choice {
        Choice::Text(text) => format!("text({text})"),
        Choice::Number(n) => format!("number({n})"),
        Choice::Nested(inner) => format!("nested({})", describe(inner)),
    }
}

fn tree(depth: i32, parent: Option<Tree>) -> Tree {
    let mut node = Tree {
        depth,
        children: Vec::new(),
        parent: parent.map(Box::new),
    };
    if depth > 0 {
        let me = Tree {
            children: Vec::new(),
            ..node.clone()
        };
        node.children = vec![tree(depth - 1, Some(me))];
    }
    node
}

impl behaviour::QueryResolvers for App {
    /// A list stream: a stream of `1..=to`; past 5, an `Err` item ends it.
    fn numbers(
        &self,
        _: &Ctx<'_>,
        args: QueryNumbersArgs,
    ) -> Result<impl Stream<Item: StreamItem<i32>> + Send + use<>, Error> {
        if args.to < 0 {
            return Err(Error::new("negative"));
        }
        Ok(iter((1..=args.to).map(|n| {
            if n > 5 {
                Err(Error::new("too many"))
            } else {
                Ok(n)
            }
        })))
    }

    /// A list stream set up asynchronously.
    async fn people(
        &self,
        _: &Ctx<'_>,
    ) -> Result<impl Stream<Item: StreamItem<Person>> + Send + use<>, Error> {
        Ok(iter([ada(), ada()]))
    }

    fn search(&self, _: &Ctx<'_>, args: QuerySearchArgs) -> Result<Vec<SearchResult>, Error> {
        Ok([SearchResult::from(ada()), SearchResult::from(r2())]
            .into_iter()
            .filter(|r| match r {
                SearchResult::Person(p) => p.name.contains(&args.term),
                SearchResult::Robot(r) => r.model.contains(&args.term),
            })
            .collect())
    }

    async fn nodes(&self, _: &Ctx<'_>) -> Result<Vec<Node>, Error> {
        Ok(vec![Node::from(r2()), ada().into()])
    }

    fn named(&self, _: &Ctx<'_>) -> Result<Option<Named>, Error> {
        Ok(Some(ada().into()))
    }

    fn echo(&self, _: &Ctx<'_>, args: QueryEchoArgs) -> Result<EchoOutput, Error> {
        // `input` has a default, so it is always present.
        Ok(echo(args.input.expect("defaulted")))
    }

    fn pick(&self, _: &Ctx<'_>, args: QueryPickArgs) -> Result<String, Error> {
        Ok(describe(&args.choice))
    }

    fn matrix(&self, _: &Ctx<'_>, args: QueryMatrixArgs) -> Result<Vec<Option<Vec<i32>>>, Error> {
        let size = args.size.unwrap_or(0);
        Ok((0..size)
            .map(|row| (row % 2 == 0).then(|| (0..size).map(|col| row * size + col).collect()))
            .collect())
    }

    fn tree(&self, _: &Ctx<'_>, args: QueryTreeArgs) -> Result<Tree, Error> {
        Ok(tree(args.depth, None))
    }

    fn r#type(&self, _: &Ctx<'_>, args: QueryTypeArgs) -> Result<String, Error> {
        Ok(format!("type:{}", args.r#match.unwrap_or_default()))
    }

    fn raw(&self, _: &Ctx<'_>, args: QueryRawArgs) -> Result<Option<Value>, Error> {
        Ok(args.value)
    }

    fn kind(&self, _: &Ctx<'_>, args: QueryKindArgs) -> Result<Kind, Error> {
        Ok(match args.kind {
            Some(Kind::Alpha) => Kind::Beta,
            Some(Kind::Beta) => Kind::Type,
            Some(Kind::Type) | None => Kind::Alpha,
        })
    }
}

impl behaviour::MutationResolvers for App {
    fn rename(&self, _: &Ctx<'_>, args: MutationRenameArgs) -> Result<Option<Person>, Error> {
        Ok((args.id == "p1").then(|| Person {
            name: args.name,
            ..ada()
        }))
    }
}

impl behaviour::SubscriptionResolvers for App {
    /// Two events: the person, then a renamed copy (`None` for unknown ids).
    fn person(
        &self,
        _: &Ctx<'_>,
        args: SubscriptionPersonArgs,
    ) -> Result<impl Stream<Item: StreamItem<Option<Person>>> + Send + use<>, Error> {
        let found = (args.id == "p1").then(ada);
        let renamed = found.clone().map(|p| Person {
            name: "Ada L.".into(),
            ..p
        });
        Ok(iter([found, renamed]))
    }

    /// Source events are people; each is mapped by `greetings_event`.
    fn greetings(
        &self,
        _: &Ctx<'_>,
        _: SubscriptionGreetingsArgs,
    ) -> Result<impl Stream<Item: StreamItem<Person>> + Send + use<>, Error> {
        let grace = Person {
            id: "p3".into(),
            name: "Grace".into(),
            ..ada()
        };
        Ok(iter([ada(), grace]))
    }

    fn greetings_event(
        &self,
        _: &Ctx<'_>,
        event: Person,
        args: SubscriptionGreetingsArgs,
    ) -> Result<String, Error> {
        if event.id == "p3" && args.polite != Some(true) {
            return Err(Error::new("impolite"));
        }
        let hello = if args.polite == Some(true) {
            "Good day"
        } else {
            "Hi"
        };
        Ok(format!("{hello}, {}", event.name))
    }

    fn names(
        &self,
        _: &Ctx<'_>,
    ) -> Result<impl Stream<Item: StreamItem<Person>> + Send + use<>, Error> {
        Ok(iter([ada()]))
    }

    async fn names_event(&self, _: &Ctx<'_>, event: Person) -> Result<String, Error> {
        Ok(event.name.to_uppercase())
    }
}

impl behaviour::PersonResolvers for App {
    /// A list stream with the typed parent and arguments.
    async fn posts(
        &self,
        _: &Ctx<'_>,
        parent: &Person,
        args: PersonPostsArgs,
    ) -> Result<impl Stream<Item: StreamItem<Option<String>>> + Send + use<>, Error> {
        let first = usize::try_from(args.first.unwrap_or(3)).unwrap_or(0);
        let posts: Vec<Option<String>> = (1..=3)
            .map(|i| (i != 2).then(|| format!("{} #{i}", parent.name)))
            .take(first)
            .collect();
        Ok(iter(posts))
    }

    /// The typed parent: reads fields directly from `&Person`.
    fn friend(&self, _: &Ctx<'_>, parent: &Person) -> Result<Option<Person>, Error> {
        self.friend_calls.fetch_add(1, Ordering::SeqCst);
        if parent.id == "p1" {
            Ok(Some(Person {
                id: "p2".into(),
                name: format!("friend of {}", parent.name),
                greeting: "Hi".into(),
            }))
        } else {
            Ok(None)
        }
    }
}

fn behaviour_server() -> (Server, Arc<AtomicUsize>) {
    let friend_calls = Arc::new(AtomicUsize::new(0));
    let server = Server::builder()
        .register(behaviour::register(App {
            friend_calls: Arc::clone(&friend_calls),
        }))
        .build()
        .unwrap();
    (server, friend_calls)
}

#[test]
fn unions_and_interfaces_resolve_to_their_concrete_types() {
    let (server, _) = behaviour_server();
    assert_eq!(
        query(
            &server,
            r#"{ search(term: "") { __typename ... on Person { name } ... on Robot { model } } }"#
        ),
        r#"{"data":{"search":[{"__typename":"Person","name":"Ada"},{"__typename":"Robot","model":"R2"}]}}"#
    );
    assert_eq!(
        query(&server, r#"{ search(term: "R") { __typename } }"#),
        r#"{"data":{"search":[{"__typename":"Robot"}]}}"#
    );
    // An async resolver returning an interface; fragments on the
    // interface and on an interface it implements.
    assert_eq!(
        query(
            &server,
            "{ nodes { __typename id ... on Named { name } } named { __typename id name } }"
        ),
        r#"{"data":{"nodes":[{"__typename":"Robot","id":"r1"},{"__typename":"Person","id":"p1","name":"Ada"}],"named":{"__typename":"Person","id":"p1","name":"Ada"}}}"#
    );
    assert_eq!(SearchResult::from(ada()).type_name(), "Person");
    assert_eq!(SearchResult::from(r2()).type_name(), "Robot");
    assert_eq!(Node::from(ada()).type_name(), "Person");
    assert_eq!(Kind::Alpha.as_str(), "ALPHA");
    assert_eq!(Kind::Type.as_str(), "type");
}

#[test]
fn per_type_registrations_compose_as_tuple() {
    let app = Arc::new(App {
        friend_calls: Arc::new(AtomicUsize::new(0)),
    });
    let server = Server::builder()
        .register((
            behaviour::register_schema,
            behaviour::register_query(Arc::clone(&app)),
            behaviour::register_mutation(Arc::clone(&app)),
            behaviour::register_subscription(Arc::clone(&app)),
            behaviour::register_person(app),
        ))
        .build()
        .unwrap();
    assert_eq!(
        query(
            &server,
            r#"{ search(term: "Ada") { __typename ... on Person { name } } }"#
        ),
        r#"{"data":{"search":[{"__typename":"Person","name":"Ada"}]}}"#
    );
}

#[test]
fn parents_are_typed_and_property_fields_need_no_resolver() {
    let (server, friend_calls) = behaviour_server();
    assert_eq!(
        query(
            &server,
            "{ named { ... on Person { greeting(polite: true) friend { name friend { name } } } } }"
        ),
        r#"{"data":{"named":{"greeting":"Hello, Ada","friend":{"name":"friend of Ada","friend":null}}}}"#
    );
    assert_eq!(friend_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        query(
            &server,
            r#"mutation { rename(id: "p1", name: "Grace") { name } }"#
        ),
        r#"{"data":{"rename":{"name":"Grace"}}}"#
    );
    // The subscription root's methods return event streams and are
    // registered as subscribe resolvers: one response per event.
    let mut events = crate::block_on(server.subscribe(Request::new(
        r#"subscription { person(id: "p1") { name } }"#,
    )))
    .unwrap();
    let mut next = || crate::block_on(events.next()).map(|r| r.to_json_string());
    assert_eq!(next().unwrap(), r#"{"data":{"person":{"name":"Ada"}}}"#);
    assert_eq!(next().unwrap(), r#"{"data":{"person":{"name":"Ada L."}}}"#);
    assert_eq!(next(), None);
    // `execute` refuses a subscription instead of running it once.
    assert!(
        query(&server, r#"subscription { person(id: "p1") { name } }"#)
            .contains("subscription entry point")
    );
    // Generated objects round-trip through `Value::Typed` and `FromValue`.
    let val = artemis_server::IntoValue::into_value(ada());
    assert_eq!(val.downcast_ref::<Person>(), Some(&ada()));
    assert_eq!(Person::from_value(&val).unwrap(), ada());
}

/// Every response of `subscription`, as JSON.
fn subscribe_all(server: &Server, subscription: &str) -> Vec<String> {
    crate::block_on(async {
        let mut stream = server.subscribe(Request::new(subscription)).await.unwrap();
        let mut out = Vec::new();
        while let Some(r) = stream.next().await {
            out.push(r.to_json_string());
        }
        out
    })
}

#[test]
fn subscription_events_are_mapped_by_the_event_method() {
    let (server, _) = behaviour_server();
    // Sync event step with the field's arguments (defaults applied).
    assert_eq!(
        subscribe_all(&server, "subscription { greetings(polite: true) }"),
        [
            r#"{"data":{"greetings":"Good day, Ada"}}"#,
            r#"{"data":{"greetings":"Good day, Grace"}}"#
        ]
    );
    // An event step error is a field error of that event; the subscription
    // goes on (here it was the last event).
    let got = subscribe_all(&server, "subscription { greetings }");
    assert_eq!(got[0], r#"{"data":{"greetings":"Hi, Ada"}}"#);
    assert!(got[1].contains(r#""message":"impolite""#), "{}", got[1]);
    assert_eq!(got.len(), 2);
    // Async event step without arguments.
    assert_eq!(
        subscribe_all(&server, "subscription { names }"),
        [r#"{"data":{"names":"ADA"}}"#]
    );
}

/// List-stream fields (`Config::list_stream` / `list_stream_async`): the
/// typed streams are collected without `@stream`, streamed item by item
/// with it, and their errors (setup or item) are field errors.
#[test]
fn async_lists_stream_their_items() {
    let (server, _) = behaviour_server();
    assert_eq!(
        query(
            &server,
            "{ numbers(to: 3) people { name posts(first: 3) } }"
        ),
        r#"{"data":{"numbers":[1,2,3],"people":[{"name":"Ada","posts":["Ada #1",null,"Ada #3"]},{"name":"Ada","posts":["Ada #1",null,"Ada #3"]}]}}"#
    );
    // A setup error and an `Err` item: field errors at the list.
    let out = query(&server, "{ numbers(to: -1) }");
    assert!(out.contains(r#""message":"negative""#), "{out}");
    let out = query(&server, "{ numbers(to: 7) }");
    assert!(out.contains(r#""message":"too many""#), "{out}");
    assert!(out.contains(r#""path":["numbers"]"#), "{out}");

    let server = Server::builder()
        .incremental_delivery(true)
        .register(behaviour::register(App {
            friend_calls: Arc::new(AtomicUsize::new(0)),
        }))
        .build()
        .unwrap();
    let payloads: Vec<String> = crate::block_on(async {
        let mut stream = server
            .execute_incremental(Request::new("{ numbers(to: 3) @stream(initialCount: 1) }"))
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(payload) = stream.next().await {
            out.push(payload.to_json_string());
        }
        out
    });
    assert_eq!(
        payloads,
        [
            r#"{"data":{"numbers":[1]},"pending":[{"id":"0","path":["numbers"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[2]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[3]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

#[test]
fn input_defaults_apply_at_every_level() {
    let (server, _) = behaviour_server();
    // The argument's default, then the input fields' defaults.
    assert_eq!(
        query(
            &server,
            "{ echo { count ratio tags kind nested { count } } }"
        ),
        r#"{"data":{"echo":{"count":3,"ratio":0.5,"tags":["default"],"kind":"BETA","nested":null}}}"#
    );
    // An explicit null is not replaced by the default; a nested input
    // gets its own defaults.
    assert_eq!(
        query(
            &server,
            r#"{ echo(input: { tags: ["a"], ratio: null, kind: type, child: { tags: [] } }) { count ratio kind nested { count ratio tags kind } } }"#
        ),
        r#"{"data":{"echo":{"count":3,"ratio":null,"kind":"type","nested":{"count":3,"ratio":0.5,"tags":[],"kind":"BETA"}}}}"#
    );
    // Variables convert the same way.
    let request = Request::new("query($input: EchoInput) { echo(input: $input) { count tags } }")
        .variable(
            "input",
            Value::object([
                ("tags", Value::List(vec![Value::from("v")])),
                ("count", Value::Int(9)),
            ]),
        );
    assert_eq!(
        run(&server, request),
        r#"{"data":{"echo":{"count":9,"tags":["v"]}}}"#
    );
}

#[test]
fn one_of_inputs_are_enums() {
    let (server, _) = behaviour_server();
    assert_eq!(
        query(
            &server,
            r#"{ a: pick(choice: { text: "x" }) b: pick(choice: { nested: { nested: { number: 3 } } }) }"#
        ),
        r#"{"data":{"a":"text(x)","b":"nested(nested(number(3)))"}}"#
    );
    let body = query(&server, r#"{ pick(choice: { text: "x", number: 1 }) }"#);
    assert!(
        body.contains("errors") && !body.contains("text(x)"),
        "{body}"
    );
}

#[test]
fn lists_recursion_keywords_scalars_and_enums() {
    let (server, _) = behaviour_server();
    assert_eq!(
        query(&server, "{ matrix m3: matrix(size: 3) }"),
        r#"{"data":{"matrix":[[0,1],null],"m3":[[0,1,2],null,[6,7,8]]}}"#
    );
    assert_eq!(
        query(
            &server,
            "{ tree(depth: 2) { depth parent { depth } children { depth parent { depth } children { depth children { depth } } } } }"
        ),
        r#"{"data":{"tree":{"depth":2,"parent":null,"children":[{"depth":1,"parent":{"depth":2},"children":[{"depth":0,"children":[]}]}]}}}"#
    );
    assert_eq!(
        query(&server, r#"{ a: type b: type(match: "x") }"#),
        r#"{"data":{"a":"type:m","b":"type:x"}}"#
    );
    assert_eq!(
        query(&server, r#"{ raw(value: { a: [1, "two", null] }) }"#),
        r#"{"data":{"raw":{"a":[1,"two",null]}}}"#
    );
    assert_eq!(
        query(
            &server,
            "{ a: kind b: kind(kind: BETA) c: kind(kind: type) }"
        ),
        r#"{"data":{"a":"BETA","b":"type","c":"ALPHA"}}"#
    );
}

// ---------------------------------------------------------------------------
// Federation
// ---------------------------------------------------------------------------

struct Subgraph {
    /// How often a `Book` reference was resolved.
    books: Arc<AtomicUsize>,
}

fn book(id: &str) -> federation::Book {
    federation::Book {
        id: id.into(),
        title: Some(format!("Book {id}")),
        pages: Some(100),
    }
}

impl federation::QueryResolvers for Subgraph {
    fn me(&self, _: &Ctx<'_>) -> Result<Option<federation::User>, Error> {
        Ok(None)
    }

    fn media(
        &self,
        _: &Ctx<'_>,
        args: federation::QueryMediaArgs,
    ) -> Result<Option<federation::Media>, Error> {
        Ok(Some(book(&args.id).into()))
    }
}

impl federation::UserEntity for Subgraph {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: federation::UserKey,
    ) -> Result<Option<federation::User>, Error> {
        let (id, email, org) = match key {
            federation::UserKey::Id { id } => {
                (id.clone(), format!("{id}@example.com"), "o1".to_owned())
            }
            federation::UserKey::OrgEmail { org, email } => {
                ("u-by-email".to_owned(), email, org.id)
            }
        };
        Ok(Some(federation::User {
            id,
            email,
            org: federation::Org {
                id: org,
                name: None,
            },
            reviews: Vec::new(),
        }))
    }
}

impl federation::AccountEntity for Subgraph {
    /// The representation carries `balance` (`@requires`).
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: federation::AccountKey,
        representation: Representation,
    ) -> Result<Option<federation::Account>, Error> {
        let balance = representation
            .fields()
            .get("balance")
            .map(Option::<f64>::from_value)
            .transpose()?
            .flatten();
        Ok(Some(federation::Account {
            uid: key.uid,
            balance,
        }))
    }
}

impl federation::AccountResolvers for Subgraph {
    fn score(
        &self,
        _: &Ctx<'_>,
        parent: &federation::Account,
        args: federation::AccountScoreArgs,
    ) -> Result<Option<i32>, Error> {
        #[allow(clippy::cast_possible_truncation)]
        Ok(parent.balance.map(|b| b as i32 * args.scale.unwrap_or(1)))
    }
}

impl federation::BookEntity for Subgraph {
    async fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: federation::BookKey,
    ) -> Result<Option<federation::Book>, Error> {
        self.books.fetch_add(1, Ordering::SeqCst);
        Ok((key.id != "missing").then(|| book(&key.id)))
    }
}

impl federation::MediaEntity for Subgraph {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: federation::MediaKey,
    ) -> Result<Option<federation::Media>, Error> {
        Ok(Some(book(&key.id).into()))
    }
}

fn federation_server(books: &Arc<AtomicUsize>) -> Server {
    Server::builder()
        .register(federation::register(Subgraph {
            books: Arc::clone(books),
        }))
        .build()
        .unwrap()
}

fn entities(server: &Server, representations: &str, selection: &str) -> String {
    query(
        server,
        &format!("{{ _entities(representations: [{representations}]) {{ {selection} }} }}"),
    )
}

#[test]
fn entities_resolve_by_every_key() {
    let books = Arc::new(AtomicUsize::new(0));
    let server = federation_server(&books);
    // Two keys: the simple one and the nested compound one.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "User", id: "u1" }, { __typename: "User", email: "e@x", org: { id: "o9" } }"#,
            "... on User { id email org { id } }"
        ),
        r#"{"data":{"_entities":[{"id":"u1","email":"u1@example.com","org":{"id":"o1"}},{"id":"u-by-email","email":"e@x","org":{"id":"o9"}}]}}"#
    );
    // A representation without a key: the runtime's error and code.
    let body = entities(
        &server,
        r#"{ __typename: "User", email: "e@x" }"#,
        "... on User { id }",
    );
    assert!(
        body.contains("representation of User does not contain its key fields")
            && body.contains("BAD_USER_INPUT"),
        "{body}"
    );
    // An async entity resolver; `None` is `null`.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Book", id: "b1" }, { __typename: "Book", id: "missing" }"#,
            "... on Book { title pages }"
        ),
        r#"{"data":{"_entities":[{"title":"Book b1","pages":100},null]}}"#
    );
    assert_eq!(books.load(Ordering::SeqCst), 2);
}

#[test]
fn entities_get_required_external_fields_and_interfaces_resolve() {
    let books = Arc::new(AtomicUsize::new(0));
    let server = federation_server(&books);
    // An extended type with `@requires`: the external field comes from the
    // representation, the field with arguments from its resolver.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Account", uid: 7, balance: 2.5 }"#,
            "... on Account { uid score(scale: 10) }"
        ),
        r#"{"data":{"_entities":[{"uid":7,"score":20}]}}"#
    );
    // An entity interface resolves to its concrete type.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Media", id: "m1" }"#,
            "__typename ... on Book { title }"
        ),
        r#"{"data":{"_entities":[{"__typename":"Book","title":"Book m1"}]}}"#
    );
    assert_eq!(
        query(&server, r#"{ media(id: "q") { __typename title } }"#),
        r#"{"data":{"media":{"__typename":"Book","title":"Book q"}}}"#
    );
}

// ---------------------------------------------------------------------------
// The conversion_errors schema
// ---------------------------------------------------------------------------

/// A scalar whose conversion fails with an internal error on `"io"` and a
/// public one on `"bad"`.
#[derive(Debug, Clone, PartialEq)]
pub struct Code(String);

impl FromValue for Code {
    fn from_value(value: &Value) -> Result<Self, Error> {
        match String::from_value(value)?.as_str() {
            "io" => Err(std::io::Error::other("secret /var/keys").into()),
            "bad" => Err(Error::new("not a code")),
            code => Ok(Self(code.to_owned())),
        }
    }
}

impl IntoValue for Code {
    fn into_value(self) -> Value {
        self.0.into()
    }
}

struct Warehouse;

impl conversion_errors::QueryResolvers for Warehouse {
    fn check(&self, _: &Ctx<'_>, args: conversion_errors::QueryCheckArgs) -> Result<String, Error> {
        Ok(args.filter.code.map_or_else(String::new, |code| code.0))
    }
}

impl conversion_errors::PartEntity for Warehouse {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: conversion_errors::PartKey,
    ) -> Result<Option<conversion_errors::Part>, Error> {
        let (code, region, serial) = match key {
            conversion_errors::PartKey::Code { code } => (code, None, None),
            conversion_errors::PartKey::RegionSerial { region, serial } => (None, region, serial),
        };
        Ok(Some(conversion_errors::Part {
            code,
            region,
            serial,
        }))
    }
}

impl conversion_errors::CrateEntity for Warehouse {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: conversion_errors::CrateKey,
    ) -> Result<Option<conversion_errors::Crate>, Error> {
        Ok(Some(conversion_errors::Crate {
            part: conversion_errors::Part {
                code: key.part.code,
                region: None,
                serial: None,
            },
        }))
    }
}

impl conversion_errors::SynchronizedPartEntity for Warehouse {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: conversion_errors::SynchronizedPartKey,
    ) -> Result<Option<conversion_errors::SynchronizedPart>, Error> {
        Ok(Some(conversion_errors::SynchronizedPart {
            externally_assigned_code_identifier: key.externally_assigned_code_identifier,
        }))
    }
}

/// The server and the internal errors its `on_internal_error` hook saw.
fn conversion_errors_server() -> (Server, Arc<Mutex<Vec<String>>>) {
    let logged = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&logged);
    let server = Server::builder()
        .on_internal_error(move |e| log.lock().unwrap().push(e.to_string()))
        .register(conversion_errors::register(Warehouse))
        .build()
        .unwrap();
    (server, logged)
}

/// An input field with a default hides an internal conversion error, and
/// names itself in a public one.
#[test]
fn input_defaults_preserve_internal_errors() {
    let (server, logged) = conversion_errors_server();
    assert_eq!(
        query(&server, "{ check(filter: {}) }"),
        r#"{"data":{"check":"ok"}}"#
    );
    let body = query(&server, r#"{ check(filter: { code: "io" }) }"#);
    assert!(
        body.contains(r#""message":"Internal server error""#)
            && body.contains("INTERNAL_SERVER_ERROR")
            && !body.contains("secret"),
        "{body}"
    );
    assert_eq!(*logged.lock().unwrap(), ["secret /var/keys"]);
    let body = query(&server, r#"{ check(filter: { code: "bad" }) }"#);
    assert!(
        body.contains("Filter.code: not a code") && body.contains("BAD_USER_INPUT"),
        "{body}"
    );
}

/// An internal error in any key field (simple, compound, nested) goes through
/// the error policy; public ones still select another key or none.
#[test]
fn entity_keys_preserve_internal_errors() {
    for (representation, ty) in [
        (r#"{ __typename: "Part", code: "io" }"#, "Part"),
        (
            r#"{ __typename: "Part", region: "eu", serial: "io" }"#,
            "Part",
        ),
        (r#"{ __typename: "Crate", part: { code: "io" } }"#, "Crate"),
        (
            r#"{ __typename: "SynchronizedPart", externallyAssignedCodeIdentifier: "io" }"#,
            "SynchronizedPart",
        ),
    ] {
        let (server, logged) = conversion_errors_server();
        let body = entities(&server, representation, "__typename");
        assert!(
            body.contains(r#""message":"Internal server error""#)
                && body.contains("INTERNAL_SERVER_ERROR")
                && !body.contains("secret"),
            "{representation}: {body}"
        );
        assert_eq!(
            *logged.lock().unwrap(),
            ["secret /var/keys"],
            "{representation}"
        );

        let body = entities(
            &server,
            &representation.replace(r#""io""#, r#""bad""#),
            "__typename",
        );
        assert!(
            body.contains(&format!(
                "representation of {ty} does not contain its key fields"
            )) && body.contains("BAD_USER_INPUT"),
            "{body}"
        );
        let body = entities(
            &server,
            &representation.replace(r#""io""#, r#""ok""#),
            "__typename",
        );
        assert_eq!(
            body,
            format!(r#"{{"data":{{"_entities":[{{"__typename":"{ty}"}}]}}}}"#)
        );
    }

    // A public failure of the first key falls back to the second.
    let (server, _) = conversion_errors_server();
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Part", code: "bad", region: "eu", serial: "s1" }"#,
            "... on Part { region serial }",
        ),
        r#"{"data":{"_entities":[{"region":"eu","serial":"s1"}]}}"#
    );
}
