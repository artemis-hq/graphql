//! Behaviour of macro-generated registrations: every parameter role, sync
//! and async functions, `&self` methods, renames, error mapping, every
//! entity form and the derives, executed through `artemis-server`.

// Async test resolvers exercise the async registration paths without
// awaiting anything.
#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unnecessary_wraps
)]

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_schema_first::{
    Enum, InputObject, Scalar, entity, entity_key, mutation, query, resolver, resolvers,
};
use artemis_server::{
    Ctx, EntityCtx, Error, FieldError, FromValue, IntoValue, Representation, Request, Server,
    ServerBuilder, ToFieldError, Value, codes,
};

fn run(server: &Server, request: Request) -> String {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(server.execute(request))
        .to_json_string()
}

fn query_json(server: &Server, query: &str) -> String {
    run(server, Request::new(query))
}

// ---------------------------------------------------------------------------
// Resolvers
// ---------------------------------------------------------------------------

const LIBRARY_SDL: &str = r#"
    type Query {
        greet(name: String!, punctuation: String = "!"): String!
        shout(text: String!): String!
        count: Int!
        tenant: String
        whoami: String!
        books(filter: BookFilter): [Book!]!
        firstBook: Book
        noop: Boolean
        argCount(a: Int, b: Int): Int!
        fail(kind: String!): String
    }
    type Mutation { addBook(title: String!, genre: Genre!): Book! }
    type Book { title: String! genre: Genre! summary: String! shelf: Int! }
    enum Genre { SCIENCE_FICTION POETRY }
    input BookFilter { genre: Genre titleContains: String limit: Int! = 10 }
"#;

#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
enum Genre {
    ScienceFiction,
    Poetry,
}

#[derive(InputObject, Debug)]
struct BookFilter {
    genre: Option<Genre>,
    title_contains: Option<String>,
    #[graphql(default = 10)]
    limit: usize,
    #[graphql(skip)]
    internal: u8,
}

struct Library {
    books: std::sync::Mutex<Vec<(String, Genre)>>,
}

#[derive(Clone)]
struct Tenant(String);

#[derive(Debug)]
enum LibraryError {
    Forbidden,
}

impl fmt::Display for LibraryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("forbidden")
    }
}

impl std::error::Error for LibraryError {}

impl ToFieldError for LibraryError {
    fn to_field_error(&self) -> FieldError {
        FieldError::new("you may not").with_extension("code", Value::from(codes::FORBIDDEN))
    }
}

fn book(title: &str, genre: Genre) -> Value {
    Value::object([
        ("title", Value::from(title)),
        ("genre", genre.into_value()),
        ("shelfNo", Value::Int(i64::try_from(title.len()).unwrap())),
    ])
}

struct LibraryResolvers {
    greeting: String,
}

#[resolvers(Book)]
impl LibraryResolvers {
    #[query]
    fn greet(&self, name: String, punctuation: Option<String>) -> String {
        format!(
            "{} {name}{}",
            self.greeting,
            punctuation.unwrap_or_default()
        )
    }

    #[query]
    async fn shout(&self, text: String) -> String {
        format!("{}! {}", self.greeting, text.to_uppercase())
    }

    #[query]
    fn count(#[data] library: &Library) -> usize {
        library.books.lock().unwrap().len()
    }

    #[query]
    async fn tenant(#[data] tenant: Option<Tenant>) -> Option<String> {
        tenant.map(|t| t.0)
    }

    #[query("whoami")]
    fn who(#[data] tenant: Option<Arc<Tenant>>, #[data] t2: Option<&Tenant>) -> String {
        assert_eq!(tenant.is_some(), t2.is_some());
        tenant.map_or_else(|| "anonymous".to_owned(), |t| t.0.clone())
    }

    #[query]
    fn books(filter: Option<BookFilter>, #[data] library: Arc<Library>) -> Vec<Value> {
        let filter = filter.unwrap_or(BookFilter {
            genre: None,
            title_contains: None,
            limit: 10,
            internal: 0,
        });
        assert_eq!(filter.internal, 0);
        library
            .books
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, g)| {
                filter.genre.is_none_or(|want| *g == want)
                    && filter
                        .title_contains
                        .as_ref()
                        .is_none_or(|s| t.contains(s.as_str()))
            })
            .take(filter.limit)
            .map(|(t, g)| book(t, *g))
            .collect()
    }

    #[query("firstBook")]
    async fn first(#[data] library: Arc<Library>) -> Result<Option<Value>, Error> {
        Ok(library
            .books
            .lock()
            .unwrap()
            .first()
            .map(|(t, g)| book(t, *g)))
    }

    #[query]
    fn noop() {}

    #[query]
    fn arg_count(ctx: &Ctx<'_>) -> usize {
        ctx.args().len()
    }

    #[query]
    fn fail(kind: String) -> Result<Option<String>, Error> {
        match kind.as_str() {
            "mapped" => Err(LibraryError::Forbidden.into()),
            "public" => Err(Error::new("bad kind").with_code(codes::BAD_USER_INPUT)),
            "internal" => Err(Error::internal_message("secret details")),
            _ => Ok(None),
        }
    }

    #[mutation]
    fn add_book(title: String, genre: Genre, #[data] library: &Library) -> Value {
        library.books.lock().unwrap().push((title.clone(), genre));
        book(&title, genre)
    }

    /// The default type `Book` from `#[resolvers(Book)]`.
    #[resolver]
    fn summary(#[parent] book: &Value, #[parent("genre")] genre: Genre) -> String {
        let title = book
            .as_object()
            .unwrap()
            .get("title")
            .unwrap()
            .as_str()
            .unwrap();
        format!("{title} ({genre:?})")
    }

    #[resolver("shelf")]
    async fn shelf_number(#[parent("shelfNo")] n: i64, #[parent] whole: Value) -> i64 {
        assert!(whole.as_object().is_some());
        n * 10
    }

    /// Unmarked methods are left alone.
    fn helper() -> u8 {
        7
    }
}

fn library_server() -> Server {
    Server::builder()
        .sdl(LIBRARY_SDL)
        .app_data(Library {
            books: std::sync::Mutex::new(vec![
                ("Dune".into(), Genre::ScienceFiction),
                ("Odes".into(), Genre::Poetry),
            ]),
        })
        .map_error_impl::<LibraryError>()
        .register(LibraryResolvers {
            greeting: "Hello".into(),
        })
        .build()
        .unwrap()
}

#[test]
fn arguments_defaults_and_self() {
    let server = library_server();
    assert_eq!(
        query_json(
            &server,
            r#"{ greet(name: "Ada") a: greet(name: "Bo", punctuation: "?") shout(text: "hi") }"#
        ),
        r#"{"data":{"greet":"Hello Ada!","a":"Hello Bo?","shout":"Hello! HI"}}"#
    );
    assert_eq!(LibraryResolvers::helper(), 7);
}

#[test]
fn injected_data_in_every_form() {
    let server = library_server();
    assert_eq!(
        query_json(&server, "{ count tenant whoami }"),
        r#"{"data":{"count":2,"tenant":null,"whoami":"anonymous"}}"#
    );
    assert_eq!(
        run(
            &server,
            Request::new("{ tenant whoami }").data(Tenant("acme".into()))
        ),
        r#"{"data":{"tenant":"acme","whoami":"acme"}}"#
    );
}

#[test]
fn input_objects_enums_and_renames() {
    let server = library_server();
    assert_eq!(
        query_json(
            &server,
            "{ books(filter: { genre: POETRY }) { title genre } firstBook { title } }"
        ),
        r#"{"data":{"books":[{"title":"Odes","genre":"POETRY"}],"firstBook":{"title":"Dune"}}}"#
    );
    assert_eq!(
        query_json(
            &server,
            r#"{ books(filter: { titleContains: "u", limit: 0 }) { title } }"#
        ),
        r#"{"data":{"books":[]}}"#
    );
    assert_eq!(
        query_json(
            &server,
            r#"mutation { addBook(title: "Ion", genre: SCIENCE_FICTION) { title genre } }"#
        ),
        r#"{"data":{"addBook":{"title":"Ion","genre":"SCIENCE_FICTION"}}}"#
    );
}

#[test]
fn parent_values_and_fields() {
    let server = library_server();
    assert_eq!(
        query_json(&server, "{ books { summary shelf } }"),
        r#"{"data":{"books":[{"summary":"Dune (ScienceFiction)","shelf":40},{"summary":"Odes (Poetry)","shelf":40}]}}"#
    );
}

#[test]
fn context_unit_and_errors() {
    let server = library_server();
    assert_eq!(
        query_json(&server, "{ noop argCount(a: 1, b: 2) }"),
        r#"{"data":{"noop":null,"argCount":2}}"#
    );
    let body = query_json(
        &server,
        r#"{ a: fail(kind: "mapped") b: fail(kind: "public") c: fail(kind: "internal") d: fail(kind: "ok") }"#,
    );
    assert!(
        body.contains(r#""message":"you may not""#) && body.contains("FORBIDDEN"),
        "{body}"
    );
    assert!(
        body.contains(r#""message":"bad kind""#) && body.contains("BAD_USER_INPUT"),
        "{body}"
    );
    assert!(
        body.contains("Internal server error") && !body.contains("secret"),
        "{body}"
    );
    assert!(body.contains(r#""d":null"#), "{body}");
}

// ---------------------------------------------------------------------------
// Free functions
// ---------------------------------------------------------------------------

#[query]
fn add(a: i32, b: i32) -> i32 {
    a + b
}

#[query("double")]
async fn twice(n: i32) -> Result<i32, std::num::TryFromIntError> {
    i32::try_from(i64::from(n) * 2)
}

#[mutation]
fn reset(#[data] counter: &AtomicUsize) -> bool {
    counter.store(0, Ordering::SeqCst);
    true
}

#[resolver(Point.norm)]
fn point_norm(#[parent("x")] x: f64, #[parent("y")] y: f64) -> f64 {
    x.hypot(y)
}

#[query]
fn origin() -> Value {
    Value::object([("x", Value::Float(3.0)), ("y", Value::Float(4.0))])
}

#[test]
fn free_functions_register_through_companions() {
    let server = Server::builder()
        .sdl(
            "type Query { add(a: Int!, b: Int!): Int! double(n: Int!): Int! origin: Point! }
             type Mutation { reset: Boolean! }
             type Point { x: Float! y: Float! norm: Float! }",
        )
        .app_data(AtomicUsize::new(3))
        .register((register_add, register_twice, register_reset))
        .register((register_point_norm, register_origin))
        .build()
        .unwrap();
    assert_eq!(
        query_json(&server, "{ add(a: 2, b: 3) double(n: 21) origin { norm } }"),
        r#"{"data":{"add":5,"double":42,"origin":{"norm":5}}}"#
    );
    let body = query_json(&server, "{ double(n: 2000000000) }");
    assert!(body.contains("Internal server error"), "{body}");
    assert_eq!(
        query_json(&server, "mutation { reset }"),
        r#"{"data":{"reset":true}}"#
    );
    // The functions themselves are unchanged and callable.
    assert_eq!(add(1, 1), 2);
}

// ---------------------------------------------------------------------------
// Entities
// ---------------------------------------------------------------------------

const ENTITY_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { ping: Boolean }
    type User @key(fields: "id") { id: ID! name: String! }
    type Team @key(fields: "id") { id: ID! size: Int! }
    type Account @key(fields: "region number") { region: String! number: Int! label: String! }
    type Item @key(fields: "sku") { sku: String! price: Int! }
    type DirectItem @key(fields: "sku") { sku: String! price: Int! }
    type Pair @key(fields: "region number") { region: String! number: Int! label: String! }
    type Stub @key(fields: "id") { id: ID! note: String! }
    type Tag @key(fields: "name") { name: String! uses: Int! }
    type BareKeyTag @key(fields: "name") { name: String! }
    type Doc @key(fields: "path") { path: String! bytes: Int! }
    type UnitLoaded @key(fields: "sku") { sku: String! price: Int! }
    type UnitRep @key(fields: "id") { id: ID! }
    type RawKeyItem @key(fields: "sku") { sku: String! price: Int! }
"#;

#[derive(Clone)]
struct PriceLoader(Arc<AtomicUsize>);

impl BatchLoader for PriceLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        skus: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        let found = skus
            .iter()
            .filter(|s| s.as_str() != "gone")
            .map(|s| {
                let price = i64::try_from(s.len()).unwrap();
                (
                    s.clone(),
                    Value::object([
                        ("sku", Value::from(s.as_str())),
                        ("price", Value::Int(price)),
                    ]),
                )
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

#[derive(Clone)]
struct PairLoader(Arc<AtomicUsize>);

impl BatchLoader for PairLoader {
    type Key = (String, i64);
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[(String, i64)],
    ) -> impl Future<Output = Result<HashMap<(String, i64), Value>, Self::Error>> + Send {
        self.0.fetch_add(1, Ordering::SeqCst);
        let found = keys
            .iter()
            .map(|(r, n)| {
                (
                    (r.clone(), *n),
                    Value::object([
                        ("region", Value::from(r.as_str())),
                        ("number", Value::Int(*n)),
                        ("label", Value::from(format!("{r}:{n}"))),
                    ]),
                )
            })
            .collect();
        std::future::ready(Ok(found))
    }
}

#[derive(InputObject)]
struct AccountKey {
    region: String,
    number: i64,
}

#[entity(UnitLoaded, key = "sku", loader = PriceLoader)]
struct UnitLoadedEntity;

#[entity(UnitRep, from_representation)]
struct UnitRepEntity;

#[entity_key(RawKeyItem, loader = PriceLoader)]
fn raw_item_key(rep: &Representation) -> Option<String> {
    rep.get("sku")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

struct Entities {
    suffix: &'static str,
}

#[resolvers]
#[entity(DirectItem, key = "sku", loader = PriceLoader)]
#[entity(Pair, key = ["region", "number"], loader = PairLoader)]
#[entity(Stub, from_representation)]
impl Entities {
    #[query]
    fn ping() -> bool {
        true
    }

    #[entity(User)]
    fn user(&self, id: String, ctx: EntityCtx<'_>) -> Option<Value> {
        assert_eq!(ctx.type_name(), "User");
        (id != "0").then(|| {
            Value::object([
                ("id", Value::from(id.as_str())),
                ("name", Value::from(format!("user {id}{}", self.suffix))),
            ])
        })
    }

    #[entity(Team)]
    async fn team(
        #[field("id")] team_id: String,
        prices: DataLoader<PriceLoader>,
    ) -> Result<Value, Error> {
        let loaded = prices.load(team_id.clone()).await?;
        let size = loaded.map_or(0, |_| 5);
        Ok(Value::object([
            ("id", Value::from(team_id)),
            ("size", Value::Int(size)),
        ]))
    }

    #[entity(Account, batch)]
    async fn accounts(keys: Vec<AccountKey>) -> Vec<Value> {
        keys.into_iter()
            .map(|k| {
                Value::object([
                    ("region", Value::from(k.region.as_str())),
                    ("number", Value::Int(k.number)),
                    ("label", Value::from(format!("{}-{}", k.region, k.number))),
                ])
            })
            .collect()
    }

    #[entity(Tag, batch)]
    fn tags(
        &self,
        #[field("name")] names: Vec<String>,
    ) -> Result<Vec<Result<Value, Error>>, Error> {
        Ok(names
            .into_iter()
            .map(|n| {
                if n == "bad" {
                    Err(Error::new("bad tag"))
                } else {
                    Ok(Value::object([
                        ("name", Value::from(format!("{n}{}", self.suffix))),
                        ("uses", Value::Int(1)),
                    ]))
                }
            })
            .collect())
    }

    #[entity(BareKeyTag, batch)]
    fn bare_key_tags(#[field] name: Vec<String>) -> Vec<Value> {
        name.into_iter()
            .map(|n| Value::object([("name", Value::from(n))]))
            .collect()
    }

    #[entity_key(Item, loader = PriceLoader, loader_name = "prices")]
    fn item_key(sku: String) -> Option<String> {
        (!sku.is_empty()).then_some(sku)
    }

    #[resolver(Stub)]
    fn note(#[parent("id")] id: String) -> String {
        format!("stub:{id}")
    }

    #[entity(Doc)]
    fn doc(rep: Representation, path: String) -> Value {
        assert_eq!(rep.type_name(), "Doc");
        Value::object([
            ("path", Value::from(path.as_str())),
            ("bytes", Value::Int(i64::try_from(path.len()).unwrap())),
        ])
    }
}

fn entity_server(batches: &Arc<AtomicUsize>) -> Server {
    let loader = PriceLoader(Arc::clone(batches));
    let named = loader.clone();
    Server::builder()
        .sdl(ENTITY_SDL)
        .loader(loader)
        .loader(PairLoader(Arc::clone(batches)))
        .loader_factory_named("prices", move || DataLoader::new(named.clone()))
        .register((
            Entities { suffix: "!" },
            UnitLoadedEntity,
            UnitRepEntity,
            register_raw_item_key,
        ))
        .build()
        .unwrap()
}

fn entities(server: &Server, reps: &str, selection: &str) -> String {
    let query = format!("{{ _entities(representations: [{reps}]) {{ {selection} }} }}");
    query_json(server, &query)
}

#[test]
fn single_entities_sync_and_async() {
    let batches = Arc::new(AtomicUsize::new(0));
    let server = entity_server(&batches);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "User", id: "1" }, { __typename: "User", id: "0" }"#,
            "... on User { id name }"
        ),
        r#"{"data":{"_entities":[{"id":"1","name":"user 1!"},null]}}"#
    );
    let body = entities(&server, r#"{ __typename: "User" }"#, "... on User { id }");
    assert!(
        body.contains("User.id is missing") && body.contains("BAD_USER_INPUT"),
        "{body}"
    );
    // Async per-representation futures share one loader batch.
    let before = batches.load(Ordering::SeqCst);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Team", id: "a" }, { __typename: "Team", id: "gone" }, { __typename: "Team", id: "b" }"#,
            "... on Team { id size }"
        ),
        r#"{"data":{"_entities":[{"id":"a","size":5},{"id":"gone","size":0},{"id":"b","size":5}]}}"#
    );
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Doc", path: "/a/b" }"#,
            "... on Doc { path bytes }"
        ),
        r#"{"data":{"_entities":[{"path":"/a/b","bytes":4}]}}"#
    );
}

#[test]
fn batch_entities() {
    let batches = Arc::new(AtomicUsize::new(0));
    let server = entity_server(&batches);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Account", region: "eu", number: 1 }, { __typename: "Account", region: "us", number: 2 }"#,
            "... on Account { label }"
        ),
        r#"{"data":{"_entities":[{"label":"eu-1"},{"label":"us-2"}]}}"#
    );
    let body = entities(
        &server,
        r#"{ __typename: "Tag", name: "x" }, { __typename: "Tag", name: "bad" }"#,
        "... on Tag { name }",
    );
    assert!(
        body.ends_with(r#""data":{"_entities":[{"name":"x!"},null]}}"#),
        "{body}"
    );
    assert!(body.contains("bad tag"), "{body}");
    let body = entities(
        &server,
        r#"{ __typename: "Account", region: "eu" }"#,
        "... on Account { label }",
    );
    assert!(body.contains("AccountKey.number is missing"), "{body}");
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "BareKeyTag", name: "alpha" }, { __typename: "BareKeyTag", name: "beta" }"#,
            "... on BareKeyTag { name }"
        ),
        r#"{"data":{"_entities":[{"name":"alpha"},{"name":"beta"}]}}"#
    );
}

#[test]
fn dataloader_entities() {
    let batches = Arc::new(AtomicUsize::new(0));
    let server = entity_server(&batches);
    // Custom key projection via #[entity_key] with named loader.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Item", sku: "abc" }, { __typename: "Item", sku: "gone" }, { __typename: "Item", sku: "abcd" }"#,
            "... on Item { sku price }"
        ),
        r#"{"data":{"_entities":[{"sku":"abc","price":3},null,{"sku":"abcd","price":4}]}}"#
    );
    assert_eq!(batches.load(Ordering::SeqCst), 1);
    let body = entities(
        &server,
        r#"{ __typename: "Item", sku: "" }"#,
        "... on Item { sku }",
    );
    assert!(body.contains("BAD_USER_INPUT"), "{body}");

    // Declarative single-key loader on #[resolvers] (no function body).
    let before = batches.load(Ordering::SeqCst);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "DirectItem", sku: "xy" }, { __typename: "DirectItem", sku: "gone" }, { __typename: "DirectItem", sku: "xyz" }"#,
            "... on DirectItem { sku price }"
        ),
        r#"{"data":{"_entities":[{"sku":"xy","price":2},null,{"sku":"xyz","price":3}]}}"#
    );
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);

    // Declarative compound tuple-key loader on #[resolvers].
    let before = batches.load(Ordering::SeqCst);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Pair", region: "eu", number: 1 }, { __typename: "Pair", region: "us", number: 2 }"#,
            "... on Pair { label }"
        ),
        r#"{"data":{"_entities":[{"label":"eu:1"},{"label":"us:2"}]}}"#
    );
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);

    // Declarative from_representation on #[resolvers] and standalone unit structs.
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "Stub", id: "42" }, { __typename: "UnitRep", id: "9" }"#,
            "... on Stub { id note } ... on UnitRep { id }"
        ),
        r#"{"data":{"_entities":[{"id":"42","note":"stub:42"},{"id":"9"}]}}"#
    );

    // Standalone unit-struct loader and free #[entity_key] taking &Representation.
    let before = batches.load(Ordering::SeqCst);
    assert_eq!(
        entities(
            &server,
            r#"{ __typename: "UnitLoaded", sku: "abcd" }, { __typename: "RawKeyItem", sku: "ab" }"#,
            "... on UnitLoaded { sku price } ... on RawKeyItem { sku price }"
        ),
        r#"{"data":{"_entities":[{"sku":"abcd","price":4},{"sku":"ab","price":2}]}}"#
    );
    assert_eq!(batches.load(Ordering::SeqCst) - before, 1);
}

// ---------------------------------------------------------------------------
// Derives
// ---------------------------------------------------------------------------

#[derive(Enum, Debug, PartialEq, Eq, Clone, Copy)]
#[graphql(rename_all = "PascalCase", name = "Size")]
enum ShirtSize {
    Small,
    #[graphql(name = "XL")]
    ExtraLarge,
}

#[derive(InputObject, Debug, PartialEq)]
#[graphql(rename_all = "snake_case")]
struct Order {
    shirt_size: ShirtSize,
    #[graphql(name = "qty", default)]
    quantity: u64,
    gift_note: Option<String>,
    tags: Vec<String>,
    nested: Option<Box<Order>>,
}

#[derive(Scalar, Debug, PartialEq, Clone)]
struct Sku(String);

#[derive(Scalar, Debug, PartialEq)]
struct Cents {
    amount: i64,
}

#[test]
fn derives_convert_both_ways() {
    let v = artemis_core::json::parse(
        r#"{"shirt_size":"XL","tags":["a"],"nested":{"shirt_size":"Small","qty":2,"tags":[]}}"#,
    )
    .unwrap();
    // JSON strings stand in for enum values (as variables do).
    let order = Order::from_value(&v).unwrap();
    assert_eq!(
        order,
        Order {
            shirt_size: ShirtSize::ExtraLarge,
            quantity: 0,
            gift_note: None,
            tags: vec!["a".into()],
            nested: Some(Box::new(Order {
                shirt_size: ShirtSize::Small,
                quantity: 2,
                gift_note: None,
                tags: vec![],
                nested: None,
            })),
        }
    );
    let err = Order::from_value(&Value::object([(
        "shirt_size",
        Value::Enum("Medium".into()),
    )]))
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Order.shirt_size: \"Medium\" is not a value of enum Size"
    );
    let err = Order::from_value(&Value::object([(
        "shirt_size",
        Value::Enum("Small".into()),
    )]))
    .unwrap_err();
    assert_eq!(err.to_string(), "Order.tags is missing");
    assert_eq!(ShirtSize::Small.into_value(), Value::Enum("Small".into()));
    assert_eq!(Sku::from_value(&Value::from("x")).unwrap(), Sku("x".into()));
    assert_eq!(Sku("y".into()).into_value(), Value::from("y"));
    assert_eq!(Option::<Sku>::from_value(&Value::Null).unwrap(), None);
    assert_eq!(
        Cents::from_value(&Value::Int(5)).unwrap(),
        Cents { amount: 5 }
    );
    assert_eq!(Cents { amount: 7 }.into_value(), Value::Int(7));
    assert!(Sku::absent().is_none());
}

fn shout(value: &Value) -> Result<Value, Error> {
    value
        .as_str()
        .map(|s| Value::from(s.to_uppercase()))
        .ok_or_else(|| Error::new("Shout must be a string").with_code(codes::BAD_USER_INPUT))
}

#[derive(Scalar, Debug)]
#[graphql(name = "Shout", serialize = shout, parse = shout)]
struct Shouted(String);

#[query]
fn echo(value: Shouted) -> Shouted {
    value
}

#[test]
fn scalar_registers_its_coercion() {
    let server = ServerBuilder::new()
        .sdl("scalar Shout type Query { echo(value: Shout!): Shout! }")
        .register((Shouted::register_scalar, register_echo))
        .build()
        .unwrap();
    assert_eq!(
        query_json(&server, r#"{ echo(value: "hi") }"#),
        r#"{"data":{"echo":"HI"}}"#
    );
    let body = query_json(&server, "{ echo(value: 3) }");
    assert!(body.contains("Shout must be a string"), "{body}");
}

// ---------------------------------------------------------------------------
// Ergonomic custom scalars: `coercer = ...`, `output_only`, `CustomScalar`,
// and `to_value` / `from_value` on third-party wrapped types
// ---------------------------------------------------------------------------

struct TaggedCoercer;

impl artemis_server::ScalarCoercer for TaggedCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, artemis_server::FieldError> {
        let s = value
            .as_str()
            .ok_or_else(|| artemis_server::FieldError::new("Tagged must be a string"))?;
        Ok(Value::String(format!("ser:{s}")))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, artemis_server::FieldError> {
        let s = value
            .as_str()
            .ok_or_else(|| artemis_server::FieldError::new("Tagged must be a string"))?;
        Ok(Value::String(format!("var:{s}")))
    }

    fn parse_literal(
        &self,
        literal: &artemis_parser::Value,
    ) -> Result<Value, artemis_server::FieldError> {
        match &literal.kind {
            artemis_parser::ValueKind::String(s) => {
                Ok(Value::String(format!("lit:{}", s.value.as_str())))
            }
            artemis_parser::ValueKind::Int(i) => Ok(Value::String(format!("lit-int:{i}"))),
            _ => Err(artemis_server::FieldError::new(
                "Tagged literal must be a string or int",
            )),
        }
    }
}

#[derive(Scalar, Debug, PartialEq)]
#[graphql(name = "Tagged", coercer = TaggedCoercer)]
struct Tagged(String);

/// Simulated third-party type that implements none of Artemis's traits, nor
/// `Clone` or `Default`.
#[derive(Debug, PartialEq)]
struct ForeignDecimal {
    mantissa: i64,
    scale: u8,
}

#[derive(Scalar, Debug, PartialEq)]
#[graphql(custom)]
struct CustomDecimal(ForeignDecimal);

struct DecimalCoercer;

impl artemis_server::ScalarCoercer for DecimalCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, artemis_server::FieldError> {
        value
            .as_str()
            .map(|s| Value::String(s.to_owned()))
            .ok_or_else(|| artemis_server::FieldError::new("Decimal must be a string"))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, artemis_server::FieldError> {
        match value {
            Value::String(s) if s.contains('.') => Ok(Value::String(s.clone())),
            Value::Int(i) => Ok(Value::String(format!("{i}.00"))),
            _ => Err(artemis_server::FieldError::new(
                "Decimal must be a decimal string or integer",
            )),
        }
    }

    fn parse_literal(
        &self,
        literal: &artemis_parser::Value,
    ) -> Result<Value, artemis_server::FieldError> {
        match &literal.kind {
            artemis_parser::ValueKind::String(s) if s.value.as_str().contains('.') => {
                Ok(Value::String(s.value.as_str().to_owned()))
            }
            artemis_parser::ValueKind::Int(i) => Ok(Value::String(format!("{i}.00"))),
            artemis_parser::ValueKind::Float(f) => Ok(Value::String(f.as_str().to_owned())),
            _ => Err(artemis_server::FieldError::new(
                "Decimal literal must be a string, int, or float",
            )),
        }
    }
}

impl artemis_server::CustomScalar for CustomDecimal {
    const NAME: &'static str = "Decimal";

    fn to_value(&self) -> Value {
        let div = 10_i64.pow(u32::from(self.0.scale));
        let whole = self.0.mantissa / div;
        let frac = (self.0.mantissa % div).abs();
        Value::String(format!(
            "{whole}.{frac:0width$}",
            width = usize::from(self.0.scale)
        ))
    }

    fn from_scalar_value(value: &Value) -> Result<Self, Error> {
        let s = value.as_str().ok_or_else(|| {
            Error::new("expected Decimal string").with_code(codes::BAD_USER_INPUT)
        })?;
        let (whole, frac) = s
            .split_once('.')
            .ok_or_else(|| Error::new("invalid Decimal").with_code(codes::BAD_USER_INPUT))?;
        let scale = u8::try_from(frac.len())
            .map_err(|_| Error::new("scale overflow").with_code(codes::BAD_USER_INPUT))?;
        let whole_i: i64 = whole
            .parse()
            .map_err(|_| Error::new("invalid whole part").with_code(codes::BAD_USER_INPUT))?;
        let frac_i: i64 = frac
            .parse()
            .map_err(|_| Error::new("invalid fractional part").with_code(codes::BAD_USER_INPUT))?;
        let factor = 10_i64.pow(u32::from(scale));
        Ok(Self(ForeignDecimal {
            mantissa: whole_i * factor + frac_i,
            scale,
        }))
    }

    fn coercer() -> impl artemis_server::ScalarCoercer + 'static {
        DecimalCoercer
    }
}

/// Simulated third-party type wrapped via inline `to_value` / `from_value`.
#[derive(Debug, PartialEq)]
struct ForeignUrl(String);

fn url_to_value(u: &InlineUrl) -> Value {
    Value::String(u.0.0.clone())
}

fn url_from_value(v: &Value) -> Result<InlineUrl, Error> {
    let s = v
        .as_str()
        .ok_or_else(|| Error::new("expected URL string").with_code(codes::BAD_USER_INPUT))?;
    Ok(InlineUrl(ForeignUrl(s.to_owned())))
}

#[derive(Scalar, Debug, PartialEq)]
#[graphql(
    name = "Url",
    to_value = url_to_value,
    from_value = url_from_value,
    coercer = TaggedCoercer
)]
struct InlineUrl(ForeignUrl);

#[derive(Scalar, Debug)]
#[graphql(output_only)]
struct RichText(String);

#[derive(Scalar, Debug)]
#[graphql(output_only, to_value = |h: &HtmlSnippet| Value::String(h.0.0.clone()))]
struct HtmlSnippet(ForeignUrl);

#[derive(artemis_schema_first::SimpleObject)]
struct Article {
    body: RichText,
    snippet: HtmlSnippet,
    price: CustomDecimal,
}

struct ErgonomicScalarResolvers;

#[resolvers]
impl ErgonomicScalarResolvers {
    #[query]
    fn tagged(v: Tagged) -> Tagged {
        v
    }

    #[query]
    fn decimal(v: CustomDecimal) -> CustomDecimal {
        v
    }

    #[query]
    fn url(v: InlineUrl) -> InlineUrl {
        v
    }

    #[query]
    fn article() -> Article {
        Article {
            body: RichText("<b>hello</b>".into()),
            snippet: HtmlSnippet(ForeignUrl("<p>world</p>".into())),
            price: CustomDecimal(ForeignDecimal {
                mantissa: 1995,
                scale: 2,
            }),
        }
    }
}

#[test]
fn scalar_coercer_output_only_custom_scalar_and_inline_fns_work_in_schema_first() {
    let server = ServerBuilder::new()
        .sdl(
            "scalar Tagged\n\
             scalar Decimal\n\
             scalar Url\n\
             scalar RichText\n\
             scalar HtmlSnippet\n\
             type Article { body: RichText! snippet: HtmlSnippet! price: Decimal! }\n\
             type Query {\n\
                 tagged(v: Tagged!): Tagged!\n\
                 decimal(v: Decimal!): Decimal!\n\
                 url(v: Url!): Url!\n\
                 article: Article!\n\
             }",
        )
        .register((
            Tagged::register_scalar,
            CustomDecimal::register_scalar,
            InlineUrl::register_scalar,
            ErgonomicScalarResolvers,
        ))
        .build()
        .unwrap();

    // `coercer = TaggedCoercer` uses custom `parse_literal` on inline literals and `serialize` on output.
    assert_eq!(
        query_json(&server, r#"{ tagged(v: "abc") }"#),
        r#"{"data":{"tagged":"ser:lit:abc"}}"#
    );
    assert_eq!(
        query_json(&server, "{ tagged(v: 42) }"),
        r#"{"data":{"tagged":"ser:lit-int:42"}}"#
    );

    // `coercer = TaggedCoercer` uses `parse_value` on variables and `serialize` on output.
    let var_resp = run(
        &server,
        Request::new("query($v: Tagged!) { tagged(v: $v) }").variables(
            artemis_core::OrderedMap::from_iter([("v".to_owned(), Value::from("abc"))]),
        ),
    );
    assert_eq!(var_resp, r#"{"data":{"tagged":"ser:var:abc"}}"#);

    // `#[graphql(custom)]` with `CustomScalar` handles inline float/int/string literals, variables, and SimpleObject fields.
    assert_eq!(
        query_json(&server, "{ decimal(v: 12.34) }"),
        r#"{"data":{"decimal":"12.34"}}"#
    );
    assert_eq!(
        query_json(&server, "{ decimal(v: 7) }"),
        r#"{"data":{"decimal":"7.00"}}"#
    );
    let dec_var_resp = run(
        &server,
        Request::new("query($d: Decimal!) { decimal(v: $d) }").variables(
            artemis_core::OrderedMap::from_iter([("d".to_owned(), Value::from("5.50"))]),
        ),
    );
    assert_eq!(dec_var_resp, r#"{"data":{"decimal":"5.50"}}"#);

    // Inline `to_value` / `from_value` + `coercer` on a third-party wrapped type.
    assert_eq!(
        query_json(&server, r#"{ url(v: "https://example.com") }"#),
        r#"{"data":{"url":"ser:lit:https://example.com"}}"#
    );

    // `#[graphql(output_only)]` (both newtype and `to_value`) and `CustomScalar` in output SimpleObject.
    assert_eq!(
        query_json(&server, "{ article { body snippet price } }"),
        r#"{"data":{"article":{"body":"<b>hello</b>","snippet":"<p>world</p>","price":"19.95"}}}"#
    );
}

#[test]
fn fast_paths_from_object_field_future_err_and_detached_self() {
    use artemis_server::{Error, FromValue, ObjectField};

    #[derive(Debug, PartialEq, Eq, Enum)]
    enum Color {
        Red,
        Blue,
    }

    #[derive(Debug, PartialEq, Eq, Scalar)]
    struct Rank(i64);

    struct CustomErr(&'static str);
    impl From<CustomErr> for Error {
        fn from(e: CustomErr) -> Self {
            Error::new(e.0)
        }
    }

    struct StatefulRes {
        prefix: String,
    }

    #[resolvers]
    impl StatefulRes {
        #[query]
        async fn tier1_ok() -> Result<String, Error> {
            Ok("t1".into())
        }

        #[query]
        async fn tier1_err() -> Result<String, Error> {
            Err(Error::new("boom1"))
        }

        #[query]
        async fn tier2_err() -> Result<String, CustomErr> {
            Err(CustomErr("boom2"))
        }

        #[query]
        async fn stateful_self(&self, name: String) -> Result<String, Error> {
            let p = self.prefix.clone();
            tokio::task::yield_now().await;
            Ok(format!("{p}:{name}"))
        }
    }

    // Enum::from_object_field across all ObjectField variants and error paths.
    assert_eq!(
        Color::from_object_field(ObjectField::Enum("RED")).unwrap(),
        Color::Red
    );
    let v = Value::Enum("BLUE".into());
    assert_eq!(
        Color::from_object_field(ObjectField::Value(&v)).unwrap(),
        Color::Blue
    );
    assert_eq!(
        Color::from_object_field(ObjectField::Owned(Value::String("RED".into()))).unwrap(),
        Color::Red
    );
    assert!(Color::from_object_field(ObjectField::Int(1)).is_err());
    assert!(Color::from_object_field(ObjectField::Enum("GREEN")).is_err());

    // Scalar::from_object_field across borrowed primitive and error paths.
    assert_eq!(
        Rank::from_object_field(ObjectField::Int(42)).unwrap(),
        Rank(42)
    );
    assert!(Rank::from_object_field(ObjectField::Str("nope")).is_err());

    let sdl = "type Query { tier1Ok: String! tier1Err: String! tier2Err: String! statefulSelf(name: String!): String! }";
    let server = Server::builder()
        .sdl(sdl)
        .register(StatefulRes {
            prefix: "hi".into(),
        })
        .build()
        .unwrap();

    assert_eq!(
        query_json(&server, r#"{ tier1Ok statefulSelf(name: "bob") }"#),
        r#"{"data":{"tier1Ok":"t1","statefulSelf":"hi:bob"}}"#
    );
    let e1 = query_json(&server, "{ tier1Err }");
    assert!(e1.contains("boom1"), "{e1}");
    let e2 = query_json(&server, "{ tier2Err }");
    assert!(e2.contains("boom2"), "{e2}");
}

#[test]
fn stateful_async_resolver_params_may_name_self() {
    trait HasId {
        type Id;
    }
    struct SelfParam;
    impl HasId for SelfParam {
        type Id = String;
    }

    #[resolvers]
    impl SelfParam {
        #[query]
        async fn echo(&self, id: <Self as HasId>::Id) -> Result<String, Error> {
            Ok(id)
        }
    }

    let server = Server::builder()
        .sdl("type Query { echo(id: String!): String! }")
        .register(SelfParam)
        .build()
        .unwrap();
    assert_eq!(
        query_json(&server, r#"{ echo(id: "x") }"#),
        r#"{"data":{"echo":"x"}}"#
    );
}
