//! Behaviour of generated code, executed through `artemis-server`: the
//! checked-in `behaviour` and `federation` snapshots, implemented here.
//! Interfaces and unions resolve to their concrete types, input defaults
//! and `@oneOf` inputs convert, recursive and nested-list types round-trip,
//! keyword names work, and entities resolve by every key form.

#![allow(clippy::unused_async_trait_impl)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_server::stream::{Stream, iter};
use artemis_server::{
    Ctx, EntityCtx, Error, FromValue, Representation, Request, Server, StreamItem, Value,
};

use crate::snapshots_compile::{behaviour, federation};

use behaviour::{
    Choice, EchoInput, EchoOutput, Kind, MutationRenameArgs, Named, Node, Person, PersonPostsArgs,
    QueryEchoArgs, QueryKindArgs, QueryMatrixArgs, QueryNumbersArgs, QueryPickArgs, QueryRawArgs,
    QuerySearchArgs, QueryTreeArgs, QueryTypeArgs, Robot, SearchResult, SubscriptionGreetingsArgs,
    SubscriptionPersonArgs, Tree,
};

fn run(server: &Server, request: Request) -> String {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(server.execute(request))
        .to_json_string()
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
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut events = rt
        .block_on(server.subscribe(Request::new(
            r#"subscription { person(id: "p1") { name } }"#,
        )))
        .unwrap();
    let mut next = || rt.block_on(events.next()).map(|r| r.to_json_string());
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
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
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
    let payloads: Vec<String> = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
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

impl federation::BlobEntity for Subgraph {
    fn resolve_reference(
        &self,
        _: &EntityCtx<'_>,
        key: federation::BlobKey,
    ) -> Result<Option<federation::Blob>, Error> {
        Ok(Some(federation::Blob {
            object: key.object,
            id: key.id,
        }))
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
    // A key field named like the generated code's `object` local.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Blob", object: "o", id: "b" }"#,
            "... on Blob { object id }"
        ),
        r#"{"data":{"_entities":[{"object":"o","id":"b"}]}}"#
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

#[test]
fn generated_fast_paths_and_fallbacks_preserve_semantics() {
    use artemis_server::{IntoValue, ObjectField, TypedObject};

    // 1. `FromValue::from_owned_value` on generated object struct: sole-owner
    // move, shared-Arc clone fallback, `Value::Object` fallback, and error.
    let sole = ada().into_value();
    assert_eq!(Person::from_owned_value(sole).unwrap(), ada());

    let shared = ada().into_value();
    let keep_alive = shared.clone();
    assert_eq!(Person::from_owned_value(shared).unwrap(), ada());
    drop(keep_alive);

    let as_obj = Value::Object(ada().to_value_object());
    assert_eq!(Person::from_owned_value(as_obj).unwrap(), ada());
    assert!(Person::from_owned_value(Value::Int(1)).is_err());

    // 2. Generated enum `from_object_field`: `Enum`, `Str`, `Owned`, `Value`, error.
    assert_eq!(
        Kind::from_object_field(ObjectField::Enum("ALPHA")).unwrap(),
        Kind::Alpha
    );
    assert_eq!(
        Kind::from_object_field(ObjectField::Str("type")).unwrap(),
        Kind::Type
    );
    assert_eq!(
        Kind::from_object_field(ObjectField::Owned(Value::Enum("BETA".into()))).unwrap(),
        Kind::Beta
    );
    let enum_val = Value::Enum("ALPHA".into());
    assert_eq!(
        Kind::from_object_field(ObjectField::Value(&enum_val)).unwrap(),
        Kind::Alpha
    );
    assert!(Kind::from_object_field(ObjectField::Enum("NOPE")).is_err());
    assert!(Kind::from_object_field(ObjectField::Int(7)).is_err());

    // 3. Single-pass `@oneOf` `FromValue`: valid, null + valid, empty, unknown, two set.
    let valid_with_null = Value::object([("text", Value::from("hi")), ("number", Value::Null)]);
    assert_eq!(
        Choice::from_value(&valid_with_null).unwrap(),
        Choice::Text("hi".into())
    );
    assert!(Choice::from_value(&Value::empty_object()).is_err());
    assert!(Choice::from_value(&Value::object([("unknown", Value::Int(1))])).is_err());
    assert!(
        Choice::from_value(&Value::object([
            ("text", Value::from("hi")),
            ("number", Value::Int(2)),
        ]))
        .is_err()
    );

    // 4. Generated `TakeFieldValue` on embedded non-null object (`User.org: Org`):
    // `take_field` moves `Org` out and produces the same `Value::Typed` as `field`.
    let mut user = federation::User {
        id: "u1".into(),
        email: "u1@example.com".into(),
        org: federation::Org {
            id: "o1".into(),
            name: Some("Acme".into()),
        },
        reviews: Vec::new(),
    };
    let borrowed = user.field("org").unwrap().into_value();
    let taken = user.take_field("org").unwrap();
    assert_eq!(
        taken.downcast_ref::<federation::Org>(),
        borrowed.downcast_ref::<federation::Org>()
    );
    assert_eq!(
        user.org,
        federation::Org {
            id: String::new(),
            name: None,
        }
    );

    // 5. `from_representation_owned` agrees with `from_representation` for
    // single-key (`BookKey`) and multi-key + nested (`UserKey`).
    let book_repr = Representation::new(Value::object([
        ("__typename", Value::from("Book")),
        ("id", Value::from("b9")),
    ]))
    .unwrap();
    assert_eq!(
        federation::BookKey::from_representation(&book_repr).unwrap(),
        federation::BookKey::from_representation_owned(book_repr).unwrap()
    );

    let nested_repr = Representation::new(Value::object([
        ("__typename", Value::from("User")),
        ("email", Value::from("a@b.c")),
        ("org", Value::object([("id", Value::from("o7"))])),
    ]))
    .unwrap();
    assert_eq!(
        federation::UserKey::from_representation(&nested_repr).unwrap(),
        federation::UserKey::from_representation_owned(nested_repr).unwrap()
    );

    let missing_repr =
        Representation::new(Value::object([("__typename", Value::from("User"))])).unwrap();
    assert!(federation::UserKey::from_representation_owned(missing_repr).is_err());
}
