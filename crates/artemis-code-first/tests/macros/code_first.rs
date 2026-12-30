//! Integration tests for `artemis-code-first`: objects, complex objects,
//! inputs, `@oneOf`, enums, unions, interfaces, custom scalars, recursive
//! types, custom root names, subscriptions, `@stream`, federation 2, and
//! runtime-only registration.

use std::collections::HashMap;
use std::future::{Future, ready};
use std::sync::Arc;

use artemis_code_first::{
    Enum, FederationVersion, Id, InputObject, Interface, Scalar, Schema, SimpleObject, Union,
    object,
};
use artemis_dataloader::BatchLoader;
use artemis_server::stream::{Stream, iter};
use artemis_server::{Ctx, Error, FromValue, Server, Value};
use artemis_test::{ExpectedError, Tester};

// ---------------------------------------------------------------------------
// 1. Full GraphQL type system: SimpleObject, ComplexObject, InputObject,
//    Enum, Union, Interface, Scalar, Recursive types, Defaults, Deprecations
// ---------------------------------------------------------------------------

fn serialize_upper(v: &Value) -> Result<Value, Error> {
    match v {
        Value::String(s) => Ok(Value::String(s.to_uppercase())),
        _ => Err(Error::new("expected string for Upper")),
    }
}

fn parse_upper(v: &Value) -> Result<Value, Error> {
    match v {
        Value::String(s) => Ok(Value::String(s.to_uppercase())),
        _ => Err(Error::new("expected string for Upper")),
    }
}

/// An uppercase string scalar.
#[derive(Scalar, Debug, Clone, PartialEq, Eq)]
#[graphql(
    serialize = serialize_upper,
    parse = parse_upper,
    specified_by = "https://example.com/upper"
)]
struct Upper(String);

/// Publication status.
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    /// Visible to everyone.
    Published,
    #[deprecated(note = "use ARCHIVED instead")]
    LegacyHidden,
    #[graphql(name = "ARCHIVED")]
    Archived,
}

#[derive(InputObject, Debug, Clone)]
struct CreateBookInput {
    title: String,
    #[graphql(default = 1)]
    edition: i64,
    #[graphql(default)]
    subtitle: Option<String>,
    status: Status,
    tag: Upper,
}

#[derive(InputObject, Debug, Clone)]
#[graphql(one_of)]
struct BookLookup {
    id: Option<Id>,
    isbn: Option<String>,
}

/// A book in the library.
#[derive(SimpleObject, Debug, Clone)]
#[graphql(complex)]
struct Book {
    id: Id,
    title: String,
    #[graphql(skip)]
    author_id: i64,
    #[graphql(skip)]
    #[allow(dead_code)]
    internal_note: String,
}

#[derive(SimpleObject, Debug, Clone)]
struct Author {
    id: Id,
    name: String,
}

#[object(complex)]
impl Book {
    /// Reads the `#[graphql(skip)]` field directly from `&self` without deserializing.
    fn author_name(&self) -> String {
        format!("Author #{}", self.author_id)
    }

    #[deprecated(note = "use authorName")]
    fn legacy_author(#[parent] book: &Book) -> String {
        format!("Legacy #{}", book.author_id)
    }
}

/// Search hit across books and authors.
#[derive(Union, Debug, Clone)]
enum SearchHit {
    Book(Book),
    Author(Author),
}

/// Anything with a globally unique ID.
#[derive(Interface, Debug, Clone)]
#[graphql(field(name = "id", ty = "Id", desc = "Unique identifier"))]
enum Node {
    Book(Book),
    Author(Author),
}

/// A recursive tree node.
#[derive(SimpleObject, Debug, Clone)]
struct TreeNode {
    label: String,
    parent: Option<Box<TreeNode>>,
    children: Vec<TreeNode>,
}

struct AppQuery {
    prefix: String,
}

#[object]
impl AppQuery {
    #[graphql(skip)]
    fn format_label(&self, s: &str) -> String {
        format!("{}:{s}", self.prefix)
    }

    fn greet(&self, #[graphql(default = "world")] name: String) -> String {
        self.format_label(&name)
    }

    fn echo_book(input: CreateBookInput) -> String {
        format!(
            "{} (ed {}, {:?}, {}, sub={:?})",
            input.title, input.edition, input.status, input.tag.0, input.subtitle
        )
    }

    fn find_book(by: BookLookup) -> Option<String> {
        by.id.map(Id::into_inner).or(by.isbn)
    }

    fn search() -> Vec<SearchHit> {
        vec![
            SearchHit::Book(Book {
                id: Id::from("b1"),
                title: "Dune".into(),
                author_id: 7,
                internal_note: "secret".into(),
            }),
            SearchHit::Author(Author {
                id: Id::from("a1"),
                name: "Frank Herbert".into(),
            }),
        ]
    }

    fn nodes() -> Vec<Node> {
        vec![
            Node::Book(Book {
                id: Id::from("b1"),
                title: "Dune".into(),
                author_id: 7,
                internal_note: "secret".into(),
            }),
            Node::Author(Author {
                id: Id::from("a1"),
                name: "Frank Herbert".into(),
            }),
        ]
    }

    fn tree() -> TreeNode {
        TreeNode {
            label: "root".into(),
            parent: None,
            children: vec![TreeNode {
                label: "child".into(),
                parent: Some(Box::new(TreeNode {
                    label: "root".into(),
                    parent: None,
                    children: Vec::new(),
                })),
                children: Vec::new(),
            }],
        }
    }

    #[graphql(stream)]
    fn numbers(#[graphql(default = 3)] to: i64) -> impl Stream<Item = i64> + Send + use<> {
        iter(1..=to)
    }

    fn ctx_check(ctx: &Ctx<'_>) -> String {
        ctx.field().name.clone()
    }
}

#[test]
fn full_type_system_and_custom_root() {
    let schema = Schema::builder()
        .query(AppQuery {
            prefix: "hi".into(),
        })
        .build();

    let sdl = schema.to_sdl();
    // Custom root name emits explicit `schema { query: AppQuery }`.
    assert!(sdl.contains("schema {"), "{sdl}");
    assert!(sdl.contains("query: AppQuery"), "{sdl}");
    // Scalar with @specifiedBy
    assert!(
        sdl.contains("scalar Upper @specifiedBy(url: \"https://example.com/upper\")"),
        "{sdl}"
    );
    // @oneOf input object
    assert!(sdl.contains("input BookLookup @oneOf"), "{sdl}");
    // Interfaces automatically wired onto concrete objects
    assert!(sdl.contains("type Book implements Node"), "{sdl}");
    assert!(sdl.contains("type Author implements Node"), "{sdl}");
    // Hidden/internal fields are NOT in SDL
    assert!(!sdl.contains("authorId"), "{sdl}");
    assert!(!sdl.contains("internalNote"), "{sdl}");
    // Complex fields ARE directly on Book
    assert!(sdl.contains("authorName: String!"), "{sdl}");
    assert!(
        sdl.contains("legacyAuthor: String! @deprecated(reason: \"use authorName\")"),
        "{sdl}"
    );
    // Enum values
    assert!(sdl.contains("PUBLISHED"), "{sdl}");
    assert!(
        sdl.contains("LEGACY_HIDDEN @deprecated(reason: \"use ARCHIVED instead\")"),
        "{sdl}"
    );
    assert!(sdl.contains("ARCHIVED"), "{sdl}");

    let server = Server::builder()
        .incremental_delivery(true)
        .register(schema)
        .build()
        .expect("valid server");
    let tester = Tester::new(server);

    // Default argument + stateful &self + skipped helper method
    tester
        .execute_blocking("{ greet custom: greet(name: \"artemis\") ctxCheck }")
        .assert_ok()
        .assert_data(r#"{"greet":"hi:world","custom":"hi:artemis","ctxCheck":"ctxCheck"}"#);

    // InputObject with default + Enum + custom Scalar
    tester
        .execute_blocking(
            r#"{ echoBook(input: { title: "Dune", status: PUBLISHED, tag: "sci-fi" }) }"#,
        )
        .assert_ok()
        .assert_data(r#"{"echoBook":"Dune (ed 1, Published, SCI-FI, sub=None)"}"#);

    // @oneOf input object valid & invalid
    tester
        .execute_blocking(r#"{ findBook(by: { isbn: "978-0441172719" }) }"#)
        .assert_ok()
        .assert_data(r#"{"findBook":"978-0441172719"}"#);
    tester
        .execute_blocking(r#"{ findBook(by: { id: "1", isbn: "x" }) }"#)
        .assert_error(ExpectedError::any());

    // Union + complex fields on Book
    tester
        .execute_blocking(
            "{ search { __typename ... on Book { id title authorName legacyAuthor } ... on Author { id name } } }",
        )
        .assert_ok()
        .assert_data(
            r#"{"search":[{"__typename":"Book","id":"b1","title":"Dune","authorName":"Author #7","legacyAuthor":"Legacy #7"},{"__typename":"Author","id":"a1","name":"Frank Herbert"}]}"#,
        );

    // Interface query
    tester
        .execute_blocking(
            "{ nodes { __typename id ... on Book { title } ... on Author { name } } }",
        )
        .assert_ok()
        .assert_data(
            r#"{"nodes":[{"__typename":"Book","id":"b1","title":"Dune"},{"__typename":"Author","id":"a1","name":"Frank Herbert"}]}"#,
        );

    // Recursive tree
    tester
        .execute_blocking("{ tree { label children { label parent { label } } } }")
        .assert_ok()
        .assert_data(
            r#"{"tree":{"label":"root","children":[{"label":"child","parent":{"label":"root"}}]}}"#,
        );

    // List stream
    tester
        .execute_blocking("{ numbers }")
        .assert_ok()
        .assert_data(r#"{"numbers":[1,2,3]}"#);
}

// ---------------------------------------------------------------------------
// 3. Federation 2 directives, batch entity resolver, & dataloader entity
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ItemLoader(Arc<HashMap<String, Item>>);

impl BatchLoader for ItemLoader {
    type Key = String;
    type Value = Item;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Item>, Self::Error>> + Send {
        let out = keys
            .iter()
            .filter_map(|k| self.0.get(k).cloned().map(|v| (k.clone(), v)))
            .collect();
        ready(Ok(out))
    }
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "id", shareable, tag = "public", complex)]
struct Item {
    id: Id,
    #[graphql(shareable)]
    name: String,
    #[graphql(inaccessible)]
    internal_score: i64,
}

#[object(complex)]
#[entity(key = "id", loader = ItemLoader)]
impl Item {}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "code", complex)]
struct Coupon {
    code: Id,
    percent: i64,
}

#[object(complex)]
impl Coupon {
    #[entity(batch)]
    async fn load_coupons(reps: Vec<artemis_server::Representation>) -> Vec<Option<Coupon>> {
        let out = reps
            .into_iter()
            .map(|r| {
                let code = r.get("code")?.as_str()?;
                (code == "SAVE10").then(|| Coupon {
                    code: Id::from(code),
                    percent: 10,
                })
            })
            .collect();
        ready(out).await
    }
}

struct FedQuery;

#[object]
impl FedQuery {
    fn item(id: Id) -> Option<Item> {
        (id == "1").then(|| Item {
            id,
            name: "Rocket".into(),
            internal_score: 99,
        })
    }

    fn coupon() -> Option<Coupon> {
        None
    }
}

#[tokio::test]
async fn federation_directives_and_entities() {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(FedQuery)
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("https://specs.apollo.dev/federation/v2.7"),
        "{sdl}"
    );
    assert!(sdl.contains("\"@key\""), "{sdl}");
    assert!(sdl.contains("\"@shareable\""), "{sdl}");
    assert!(sdl.contains("\"@tag\""), "{sdl}");
    assert!(sdl.contains("\"@inaccessible\""), "{sdl}");

    let mut map = HashMap::new();
    map.insert(
        "1".to_owned(),
        Item {
            id: Id::from("1"),
            name: "Rocket".into(),
            internal_score: 99,
        },
    );

    let server = Server::builder()
        .loader(ItemLoader(Arc::new(map)))
        .register(schema)
        .build()
        .expect("valid federated server");

    let tester = Tester::new(server);
    tester
        .query(
            "query($r: [_Any!]!) {
                _entities(representations: $r) {
                    ... on Item { id name }
                    ... on Coupon { code percent }
                }
            }",
        )
        .variables_json(
            r#"{"r":[{"__typename":"Item","id":"1"},{"__typename":"Coupon","code":"SAVE10"},{"__typename":"Coupon","code":"NOPE"}]}"#,
        )
        .execute()
        .await
        .assert_ok()
        .assert_data(
            r#"{"_entities":[{"id":"1","name":"Rocket"},{"code":"SAVE10","percent":10},null]}"#,
        );
}

/// A key type whose conversion fails with an internal error on `"io"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ShelfCode(String);

impl FromValue for ShelfCode {
    fn from_value(value: &Value) -> Result<Self, Error> {
        match String::from_value(value)?.as_str() {
            "io" => Err(std::io::Error::other("secret /var/keys").into()),
            "bad" => Err(Error::new("not a shelf code")),
            code => Ok(Self(code.to_owned())),
        }
    }
}

#[derive(Clone)]
struct ShelfLoader;

impl BatchLoader for ShelfLoader {
    type Key = (ShelfCode, String);
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<HashMap<Self::Key, Value>, Self::Error>> + Send {
        let out = keys
            .iter()
            .map(|key| {
                let found = Value::object([("code", Value::from(key.0.0.as_str()))]);
                (key.clone(), found)
            })
            .collect();
        ready(Ok(out))
    }
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "code region", complex)]
struct Shelf {
    code: String,
    region: String,
}

#[object(complex)]
impl Shelf {
    #[entity_key(loader = ShelfLoader)]
    fn shelf_key(code: ShelfCode, region: String) -> (ShelfCode, String) {
        (code, region)
    }
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "code region", complex)]
struct Rack {
    code: String,
    region: String,
}

#[object(complex)]
#[entity(key = ["code", "region"], loader = ShelfLoader)]
impl Rack {}

struct ShelfQuery;

#[object]
impl ShelfQuery {
    fn shelf() -> Option<Shelf> {
        None
    }

    fn rack() -> Option<Rack> {
        None
    }
}

/// Method-level `#[entity_key]` and compound `key = [..]` hide an internal
/// conversion error and report a public one as a missing key.
#[tokio::test]
async fn entity_key_projections_preserve_internal_errors() {
    let server = Server::builder()
        .loader(ShelfLoader)
        .register(Schema::builder().query(ShelfQuery).build())
        .build()
        .expect("valid federated server");

    for ty in ["Shelf", "Rack"] {
        let response = server
            .execute(artemis_server::Request::new(format!(
                r#"{{ _entities(representations: [
                    {{ __typename: "{ty}", code: "A1", region: "eu" }},
                    {{ __typename: "{ty}", code: "io", region: "eu" }},
                    {{ __typename: "{ty}", code: "bad", region: "eu" }}
                ]) {{ ... on {ty} {{ code }} }} }}"#
            )))
            .await;
        let errors: Vec<_> = response
            .errors
            .iter()
            .map(|e| (e.message.as_str(), e.extensions.get("code").cloned()))
            .collect();
        assert_eq!(
            errors,
            [
                (
                    "Internal server error",
                    Some(Value::from("INTERNAL_SERVER_ERROR"))
                ),
                (
                    format!("representation of {ty} does not contain its key fields").as_str(),
                    Some(Value::from("BAD_USER_INPUT"))
                ),
            ]
        );
    }
}

#[derive(Default)]
struct ExtraObject {
    prefix: &'static str,
}

#[object]
impl ExtraObject {
    fn tag(&self) -> String {
        format!("{}:ok", self.prefix)
    }
}

struct ObjectBuilderQuery;

#[object]
impl ObjectBuilderQuery {
    fn ping() -> bool {
        true
    }
}

#[tokio::test]
async fn schema_builder_object_registers_additional_object_type() {
    let schema = Schema::builder()
        .query(ObjectBuilderQuery)
        .object(ExtraObject { prefix: "cf" })
        .build();
    let sdl = schema.to_sdl();
    assert!(sdl.contains("type ExtraObject"), "{sdl}");

    // Verify `ExtraObject`'s stateful resolver was registered by building an
    // executable server whose Query references `ExtraObject`.
    let server = Server::builder()
        .sdl("type Query { extra: ExtraObject! }")
        .register(
            Schema::builder()
                .object(ExtraObject { prefix: "cf" })
                .build(),
        )
        .query("extra", |_| {
            Ok(Value::Object(artemis_server::OrderedMap::new()))
        })
        .build()
        .expect("valid server");

    Tester::new(server)
        .execute("{ extra { tag } }")
        .await
        .assert_ok()
        .assert_data(r#"{"extra":{"tag":"cf:ok"}}"#);
}

// ---------------------------------------------------------------------------
// 4. Expansion-time validated SDL strings, repeatable directives, and `ty`
// ---------------------------------------------------------------------------

#[derive(InputObject, Debug, Clone)]
struct FilterInput {
    #[graphql(default_sdl = "\"all\"")]
    scope: Option<String>,
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(
    complex,
    key = "id",
    key(fields = "slug", resolvable = false),
    tag = "v1",
    tag = "public",
    directive = "@cacheControl(maxAge: 60)",
    directive = "audit(level: HIGH)"
)]
struct Article {
    id: Id,
    slug: String,
}

#[object(complex)]
#[entity(from_representation)]
impl Article {
    fn summary(&self, #[graphql(default_sdl = "\"short\"")] format: Option<String>) -> String {
        format!("{}:{}", self.slug, format.as_deref().unwrap_or("short"))
    }
}

#[derive(Interface, Debug, Clone)]
#[graphql(field(
    name = "summary",
    ty = "String",
    arg(name = "format", ty = "Option<String>", default_sdl = "\"short\"")
))]
enum Tagged {
    Article(Article),
}

struct ExtraQuery;

#[object]
impl ExtraQuery {
    fn article(
        #[arg("articleId")]
        #[graphql(desc = "Article identifier")]
        id: Id,
        #[graphql(default_sdl = "10")] limit: Option<i64>,
        filter: Option<FilterInput>,
    ) -> Article {
        let scope = filter
            .and_then(|f| f.scope)
            .unwrap_or_else(|| "all".to_owned());
        Article {
            id,
            slug: format!("{scope}-{}", limit.unwrap_or(10)),
        }
    }

    fn tagged() -> Vec<Tagged> {
        vec![Tagged::Article(Article {
            id: Id::from("t1"),
            slug: "tagged".into(),
        })]
    }

    #[graphql(ty = "Option<bool>")]
    fn noop_with_explicit_ty() {}
}

#[test]
fn valid_default_sdl_directives_and_unit_with_ty_override() {
    let schema = Schema::builder().query(ExtraQuery).build();
    let sdl = schema.to_sdl();

    assert!(sdl.contains(r#"scope: String = "all""#), "{sdl}");
    assert!(sdl.contains(r#"format: String = "short""#), "{sdl}");
    assert!(sdl.contains("limit: Int = 10"), "{sdl}");
    assert!(sdl.contains("articleId: ID!"), "{sdl}");
    assert!(sdl.contains(r#"@key(fields: "id")"#), "{sdl}");
    assert!(
        sdl.contains(r#"@key(fields: "slug", resolvable: false)"#),
        "{sdl}"
    );
    assert!(sdl.contains(r#"@tag(name: "v1")"#), "{sdl}");
    assert!(sdl.contains(r#"@tag(name: "public")"#), "{sdl}");
    assert!(sdl.contains("@cacheControl(maxAge: 60)"), "{sdl}");
    assert!(sdl.contains("@audit(level: HIGH)"), "{sdl}");
    assert!(sdl.contains("noopWithExplicitTy: Boolean"), "{sdl}");

    let server = Server::builder()
        .sdl(
            "directive @cacheControl(maxAge: Int!) on OBJECT\n\
             directive @audit(level: AuditLevel!) on OBJECT\n\
             enum AuditLevel { HIGH LOW }",
        )
        .register(schema)
        .build()
        .expect("valid server");
    Tester::new(server)
        .execute_blocking(
            r#"{ article(articleId: "1") { id slug summary } tagged { summary } noopWithExplicitTy }"#,
        )
        .assert_ok()
        .assert_data(
            r#"{"article":{"id":"1","slug":"all-10","summary":"all-10:short"},"tagged":[{"summary":"tagged:short"}],"noopWithExplicitTy":null}"#,
        );
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "id")]
struct Fed211Item {
    id: Id,
    label: Upper,
}

struct Fed211Query;

#[object]
impl Fed211Query {
    fn item(id: Id, label: Upper) -> Fed211Item {
        Fed211Item { id, label }
    }
}

#[test]
fn federation_v2_11_and_conditional_scalars_with_code_first_macros() {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_11)
        .query(Fed211Query)
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("https://specs.apollo.dev/federation/v2.11"),
        "{sdl}"
    );

    let strict = artemis_server::Requirements {
        scalars: true,
        ..artemis_server::Requirements::default()
    };

    // Platform registers `Upper` (overridden by `#[derive(Scalar)]`'s Required
    // registration) and an unused `DateTime` (skipped silently).
    let server = Server::builder()
        .requirements(strict)
        .scalar_if_declared("DateTime", |v| Ok(v.clone()), |v| Ok(v.clone()))
        .scalar_if_declared(
            "Upper",
            |v| Ok(Value::from(v.as_str().unwrap_or_default().to_lowercase())),
            |v| Ok(Value::from(v.as_str().unwrap_or_default().to_lowercase())),
        )
        .register(schema)
        .entity_from_representation("Fed211Item")
        .build()
        .expect("federation v2.11 code-first schema builds with conditional scalars");

    assert!(server.is_federated());
    Tester::new(server)
        .execute_blocking(r#"{ item(id: "1", label: "hello") { id label } }"#)
        .assert_ok()
        .assert_data(r#"{"item":{"id":"1","label":"HELLO"}}"#);
}

#[test]
#[expect(clippy::too_many_lines)]
fn ergonomic_scalars_coercer_output_only_and_custom_scalar_in_code_first() {
    use artemis_code_first::{CustomScalar, ScalarCoercer};
    use artemis_server::FieldError;

    struct CustomLiteralCoercer;

    impl ScalarCoercer for CustomLiteralCoercer {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            let s = value
                .as_str()
                .ok_or_else(|| FieldError::new("expected string"))?;
            Ok(Value::String(format!("out:{s}")))
        }

        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            let s = value
                .as_str()
                .ok_or_else(|| FieldError::new("expected string"))?;
            Ok(Value::String(format!("var:{s}")))
        }

        fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
            match &literal.kind {
                artemis_parser::ValueKind::String(s) => {
                    Ok(Value::String(format!("lit:{}", s.value.as_str())))
                }
                artemis_parser::ValueKind::Int(i) => Ok(Value::String(format!("lit-int:{i}"))),
                _ => Err(FieldError::new("expected string or int literal")),
            }
        }
    }

    #[derive(Scalar, Debug, Clone)]
    #[graphql(name = "TagScalar", coercer = CustomLiteralCoercer)]
    struct TagScalar(String);

    #[derive(Scalar, Debug, Clone)]
    #[graphql(output_only)]
    struct RichBody(String);

    /// Simulated third-party type with no Artemis trait impls.
    struct ForeignStamp(i64);

    #[derive(Scalar)]
    #[graphql(custom)]
    struct Stamp(ForeignStamp);

    struct StampCoercer;

    impl ScalarCoercer for StampCoercer {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            value
                .as_i64()
                .map(|n| Value::String(format!("ts:{n}")))
                .ok_or_else(|| FieldError::new("expected int timestamp"))
        }

        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            match value {
                Value::Int(n) => Ok(Value::Int(*n)),
                Value::String(s) => s
                    .strip_prefix("ts:")
                    .and_then(|n| n.parse::<i64>().ok())
                    .map(Value::Int)
                    .ok_or_else(|| FieldError::new("invalid timestamp string")),
                _ => Err(FieldError::new("expected timestamp")),
            }
        }

        fn parse_literal(&self, literal: &artemis_parser::Value) -> Result<Value, FieldError> {
            match &literal.kind {
                artemis_parser::ValueKind::Int(i) => i
                    .parse::<i64>()
                    .map(Value::Int)
                    .map_err(|_| FieldError::new("timestamp int out of range")),
                artemis_parser::ValueKind::String(s) => s
                    .value
                    .as_str()
                    .strip_prefix("ts:")
                    .and_then(|n| n.parse::<i64>().ok())
                    .map(Value::Int)
                    .ok_or_else(|| FieldError::new("invalid timestamp literal")),
                _ => Err(FieldError::new("expected timestamp literal")),
            }
        }
    }

    impl CustomScalar for Stamp {
        const NAME: &'static str = "Timestamp";

        fn to_value(&self) -> Value {
            Value::Int(self.0.0)
        }

        fn from_scalar_value(value: &Value) -> Result<Self, Error> {
            value
                .as_i64()
                .map(|n| Self(ForeignStamp(n)))
                .ok_or_else(|| Error::new("expected int"))
        }

        fn coercer() -> impl ScalarCoercer + 'static {
            StampCoercer
        }
    }

    #[derive(SimpleObject)]
    struct Post {
        body: RichBody,
        created_at: Stamp,
    }

    struct ScalarQuery;

    #[object(name = "Query")]
    impl ScalarQuery {
        fn echo_tag(v: TagScalar) -> TagScalar {
            v
        }

        fn echo_stamp(v: Stamp) -> Stamp {
            v
        }

        fn post() -> Post {
            Post {
                body: RichBody("<p>hi</p>".into()),
                created_at: Stamp(ForeignStamp(1_700_000_000)),
            }
        }
    }

    let schema = Schema::builder().query(ScalarQuery).build();
    let sdl = schema.to_sdl();
    assert!(sdl.contains("scalar TagScalar"), "{sdl}");
    assert!(sdl.contains("scalar RichBody"), "{sdl}");
    assert!(sdl.contains("scalar Timestamp"), "{sdl}");

    let server = Server::builder().register(schema).build().expect("builds");
    let tester = Tester::new(server);

    // Inline literal -> `parse_literal` -> `serialize`.
    tester
        .execute_blocking(r#"{ echoTag(v: "x") echoStamp(v: "ts:42") post { body createdAt } }"#)
        .assert_ok()
        .assert_data(
            r#"{"echoTag":"out:lit:x","echoStamp":"ts:42","post":{"body":"<p>hi</p>","createdAt":"ts:1700000000"}}"#,
        );

    // Variable input -> `parse_value` -> `serialize`.
    tester
        .query("query($t: TagScalar!, $s: Timestamp!) { echoTag(v: $t) echoStamp(v: $s) }")
        .variables_json(r#"{"t":"y","s":99}"#)
        .execute_blocking()
        .assert_ok()
        .assert_data(r#"{"echoTag":"out:var:y","echoStamp":"ts:99"}"#);
}

// ---------------------------------------------------------------------------
// `#[rep]` typed representations on `#[object]` entities
// ---------------------------------------------------------------------------

#[derive(artemis_code_first::Representation)]
struct CodeRep {
    code: String,
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "code", complex)]
struct SingleRep {
    code: String,
}

#[object(complex)]
impl SingleRep {
    /// The raw representation is moved while `key` is read from it, so the
    /// extraction must run first whatever the parameter order.
    #[entity]
    async fn load(raw: artemis_server::Representation, #[rep] key: CodeRep) -> SingleRep {
        ready(()).await;
        SingleRep {
            code: format!("{}/{}", raw.type_name(), key.code),
        }
    }
}

#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "code", complex)]
struct BatchRep {
    code: String,
}

#[object(complex)]
impl BatchRep {
    #[entity(batch)]
    fn load(#[rep] keys: Vec<CodeRep>) -> Vec<BatchRep> {
        keys.into_iter()
            .map(|k| BatchRep { code: k.code })
            .collect()
    }
}

struct RepQuery;

#[object]
impl RepQuery {
    fn single() -> Option<SingleRep> {
        None
    }

    fn batch() -> Option<BatchRep> {
        None
    }
}

#[tokio::test]
async fn rep_params_on_object_entities() {
    let server = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(RepQuery)
        .build()
        .into_server_builder()
        .build()
        .unwrap();
    let resp = server
        .execute(artemis_server::Request::new(
            r#"{ _entities(representations: [
                { __typename: "SingleRep", code: "s" },
                { __typename: "SingleRep" },
                { __typename: "BatchRep", code: 1 },
                { __typename: "BatchRep", code: "b" }
            ]) { ... on SingleRep { code } ... on BatchRep { code } } }"#,
        ))
        .await;
    assert_eq!(
        resp.data.as_ref().unwrap().to_json_string(),
        r#"{"_entities":[{"code":"SingleRep/s"},null,null,{"code":"b"}]}"#
    );
    let messages: Vec<_> = resp.errors.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(
        messages,
        [
            "representation for \"SingleRep\" is missing required field \"code\"",
            "representation for \"BatchRep\" has invalid field \"code\": expected String, found Int",
        ]
    );
}
