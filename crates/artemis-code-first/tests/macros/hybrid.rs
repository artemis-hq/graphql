//! Hybrid subgraph integration tests: combining `.graphql` SDL +
//! `artemis-schema-first` + `artemis-code-first` in a single Rust module and
//! single `ServerBuilder` using one unified set of derives (`SimpleObject`,
//! `InputObject`, `Enum`, `Scalar`) with zero macro collisions.

use artemis_code_first::{
    Enum, External, Id, InputObject, Scalar, Schema, SimpleObject, define_external_type, object,
};
use artemis_schema_first::resolvers;
use artemis_server::{Error, Server, Value};
use artemis_test::Tester;

// Verify that glob-importing both crates does not collide on the four unified
// derives because `artemis-code-first` re-exports the exact macros defined in
// `artemis-schema-first`.
mod glob_import_check {
    #[allow(unused_imports)]
    use artemis_code_first::*;
    #[allow(unused_imports)]
    use artemis_schema_first::*;

    #[derive(SimpleObject)]
    #[allow(dead_code)]
    struct SharedObj {
        id: Id,
    }

    #[derive(InputObject)]
    #[allow(dead_code)]
    struct SharedInput {
        q: String,
    }

    #[derive(Enum)]
    #[allow(dead_code)]
    enum SharedEnum {
        A,
    }

    #[derive(Scalar)]
    #[allow(dead_code)]
    struct SharedScalar(String);
}

// ---------------------------------------------------------------------------
// 1. Legacy SDL + External<T> wrapper + unified InputObject
// ---------------------------------------------------------------------------

const LEGACY_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

    type Query {
        legacyUser(id: ID!, filter: LegacyFilter): LegacyUser
    }

    input LegacyFilter {
        includeInactive: Boolean = false
    }

    type LegacyUser @key(fields: "id") {
        id: ID!
        name: String!
    }
"#;

#[derive(InputObject, Debug)]
struct LegacyFilter {
    #[graphql(default = false)]
    include_inactive: bool,
}

struct LegacyResolvers;

#[resolvers]
impl LegacyResolvers {
    #[query]
    fn legacy_user(id: String, filter: Option<LegacyFilter>) -> Option<Value> {
        let include_inactive = filter.is_some_and(|f| f.include_inactive);
        if id == "u1" || (id == "u2" && include_inactive) {
            Some(Value::object([
                ("id", Value::from(id.as_str())),
                (
                    "name",
                    Value::from(if id == "u1" { "Ada" } else { "Grace" }),
                ),
            ]))
        } else {
            None
        }
    }

    #[entity(LegacyUser)]
    fn resolve_legacy_user(id: String) -> Option<Value> {
        (id == "u1")
            .then(|| Value::object([("id", Value::from("u1")), ("name", Value::from("Ada"))]))
    }
}

define_external_type!(LegacyUser);

/// A review authored by a user, defined purely code-first.
#[derive(SimpleObject, Debug, Clone)]
struct LegacyReview {
    id: Id,
    rating: i64,
    body: String,
    author: External<LegacyUser>,
}

#[derive(InputObject, Debug)]
struct ReviewFilter {
    #[graphql(default = 1)]
    min_rating: i64,
}

struct QueryExt;

#[object(extends, name = "Query")]
impl QueryExt {
    fn top_reviews(filter: Option<ReviewFilter>) -> Vec<LegacyReview> {
        let min = filter.map_or(1, |f| f.min_rating);
        let all = vec![
            LegacyReview {
                id: Id::from("r1"),
                rating: 5,
                body: "Stellar!".into(),
                author: External::new(Value::object([
                    ("id", Value::from("u1")),
                    ("name", Value::from("Ada")),
                ])),
            },
            LegacyReview {
                id: Id::from("r2"),
                rating: 2,
                body: "Okay".into(),
                author: External::new(Value::object([
                    ("id", Value::from("u1")),
                    ("name", Value::from("Ada")),
                ])),
            },
        ];
        all.into_iter().filter(|r| r.rating >= min).collect()
    }
}

struct LegacyUserExt;

#[object(extends, name = "LegacyUser")]
impl LegacyUserExt {
    /// Code-first field added onto the SDL-defined `LegacyUser` entity.
    fn reviews(#[parent("id")] user_id: String) -> Vec<LegacyReview> {
        if user_id == "u1" {
            vec![LegacyReview {
                id: Id::from("r1"),
                rating: 5,
                body: "Stellar!".into(),
                author: External::new(Value::object([
                    ("id", Value::from("u1")),
                    ("name", Value::from("Ada")),
                ])),
            }]
        } else {
            Vec::new()
        }
    }
}

#[tokio::test]
async fn hybrid_schema_first_and_code_first_subgraph() {
    let code_first = Schema::builder()
        // SDL already carries the federation @link directive.
        .disable_federation_link()
        .extend_object(QueryExt)
        .extend_object(LegacyUserExt)
        .build();

    let server = Server::builder()
        .sdl_named("legacy.graphql", LEGACY_SDL)
        .register(LegacyResolvers)
        .register(code_first)
        .build()
        .expect("hybrid server builds cleanly");

    let tester = Tester::new(server);

    tester
        .execute(
            r#"{
                legacyUser(id: "u1") {
                    id
                    name
                    reviews {
                        id
                        rating
                        body
                        author { name }
                    }
                }
                topReviews(filter: { minRating: 4 }) {
                    id
                    rating
                    author { id name }
                }
            }"#,
        )
        .await
        .assert_ok()
        .assert_data(
            r#"{"legacyUser":{"id":"u1","name":"Ada","reviews":[{"id":"r1","rating":5,"body":"Stellar!","author":{"name":"Ada"}}]},"topReviews":[{"id":"r1","rating":5,"author":{"id":"u1","name":"Ada"}}]}"#,
        );

    tester
        .query(
            "query($r: [_Any!]!) {
                _entities(representations: $r) {
                    ... on LegacyUser {
                        id
                        name
                        reviews { id rating }
                    }
                }
            }",
        )
        .variables_json(r#"{"r":[{"__typename":"LegacyUser","id":"u1"}]}"#)
        .execute()
        .await
        .assert_ok()
        .assert_data(
            r#"{"_entities":[{"id":"u1","name":"Ada","reviews":[{"id":"r1","rating":5}]}]}"#,
        );
}

// ---------------------------------------------------------------------------
// 2. Shared Rust domain structs across SDL + #[resolvers] and code-first
// ---------------------------------------------------------------------------

const CATALOG_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

    scalar Isbn

    enum Genre {
        SCI_FI
        HISTORY
    }

    input BookFilter {
        genre: Genre
    }

    type Query {
        book(id: ID!): Book
        books(filter: BookFilter): [Book!]!
    }

    type Book @key(fields: "id") {
        id: ID!
        title: String!
        genre: Genre!
        isbn: Isbn!
    }
"#;

fn serialize_isbn(v: &Value) -> Result<Value, Error> {
    let s = v.as_str().ok_or_else(|| Error::new("expected string"))?;
    Ok(Value::from(format!("ISBN:{s}")))
}

fn parse_isbn(v: &Value) -> Result<Value, Error> {
    let s = v.as_str().ok_or_else(|| Error::new("expected string"))?;
    Ok(Value::from(s.strip_prefix("ISBN:").unwrap_or(s)))
}

#[derive(Scalar, Debug, Clone, PartialEq, Eq)]
#[graphql(serialize = serialize_isbn, parse = parse_isbn)]
struct Isbn(String);

#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
enum Genre {
    SciFi,
    History,
}

#[derive(InputObject, Debug)]
struct BookFilter {
    genre: Option<Genre>,
}

/// Shared domain struct: returned from SDL-backed `#[resolvers]`, read via
/// typed `&Book` (including its `#[graphql(skip)]` field) by code-first
/// extensions, and embedded directly in code-first `BookReview`.
#[derive(SimpleObject, Debug, Clone)]
#[graphql(key = "id")]
struct Book {
    id: Id,
    title: String,
    genre: Genre,
    isbn: Isbn,
    #[graphql(skip)]
    author_name: String,
}

fn sample_books() -> Vec<Book> {
    vec![
        Book {
            id: Id::from("b1"),
            title: "Dune".into(),
            genre: Genre::SciFi,
            isbn: Isbn("978-0441172719".into()),
            author_name: "Frank Herbert".into(),
        },
        Book {
            id: Id::from("b2"),
            title: "SPQR".into(),
            genre: Genre::History,
            isbn: Isbn("978-0871404237".into()),
            author_name: "Mary Beard".into(),
        },
    ]
}

struct CatalogResolvers;

#[resolvers]
impl CatalogResolvers {
    #[query]
    fn book(id: Id) -> Option<Book> {
        sample_books().into_iter().find(|b| b.id == id)
    }

    #[query]
    fn books(filter: Option<BookFilter>) -> Vec<Book> {
        let want = filter.and_then(|f| f.genre);
        sample_books()
            .into_iter()
            .filter(|b| want.is_none_or(|g| b.genre == g))
            .collect()
    }

    #[entity(Book)]
    fn resolve_book(id: Id) -> Option<Book> {
        sample_books().into_iter().find(|b| b.id == id)
    }
}

/// Code-first type directly embedding the shared `Book` struct (no `External<T>`
/// wrapper and no duplicate struct definition).
#[derive(SimpleObject, Debug, Clone)]
struct BookReview {
    id: Id,
    rating: i64,
    book: Book,
}

struct BookCodeFirstExt;

#[object(extends, name = "Book")]
impl BookCodeFirstExt {
    /// Code-first field reading the shared `Book`'s skipped `author_name` field
    /// via zero-copy `#[parent] book: &Book`.
    fn byline(#[parent] book: &Book) -> String {
        format!("{} by {}", book.title, book.author_name)
    }

    fn reviews(#[parent] book: &Book) -> Vec<BookReview> {
        vec![BookReview {
            id: Id::from(format!("rev-{}", book.id.as_str())),
            rating: 5,
            book: book.clone(),
        }]
    }
}

struct CatalogQueryExt;

#[object(extends, name = "Query")]
impl CatalogQueryExt {
    fn featured_review(#[arg("bookId")] id: Id) -> Option<BookReview> {
        sample_books()
            .into_iter()
            .find(|b| b.id == id)
            .map(|book| BookReview {
                id: Id::from("featured"),
                rating: 5,
                book,
            })
    }
}

#[tokio::test]
async fn hybrid_shared_struct_between_sdl_resolvers_and_code_first() {
    let code_first = Schema::builder()
        .disable_federation_link()
        // `Book` is defined in `CATALOG_SDL`; mark it external so code-first
        // references `Book` directly without emitting a duplicate `type Book`.
        .external_type::<Book>()
        .extend_object(BookCodeFirstExt)
        .extend_object(CatalogQueryExt)
        .build();

    let cf_sdl = code_first.to_sdl();
    assert!(
        !cf_sdl.lines().any(|l| l.starts_with("type Book ")),
        "{cf_sdl}"
    );
    assert!(cf_sdl.contains("extend type Book"), "{cf_sdl}");
    assert!(cf_sdl.contains("type BookReview"), "{cf_sdl}");
    assert!(cf_sdl.contains("book: Book!"), "{cf_sdl}");
    assert!(
        cf_sdl.contains("featuredReview(bookId: ID!): BookReview"),
        "{cf_sdl}"
    );

    let server = Server::builder()
        .sdl_named("catalog.graphql", CATALOG_SDL)
        .register((Isbn::register_scalar, CatalogResolvers))
        .register(code_first)
        .build()
        .expect("hybrid server with shared struct builds cleanly");

    let tester = Tester::new(server);

    let resp = tester
        .execute(
            r#"{
                book(id: "b1") {
                    id
                    title
                    genre
                    isbn
                    byline
                    reviews {
                        id
                        rating
                        book { id byline }
                    }
                }
                books(filter: { genre: HISTORY }) {
                    id
                    byline
                }
                featuredReview(bookId: "b2") {
                    id
                    book { title isbn byline }
                }
            }"#,
        )
        .await;
    resp.assert_ok();
    assert_eq!(
        resp.to_json_string(),
        concat!(
            r#"{"data":{"book":{"id":"b1","title":"Dune","genre":"SCI_FI","isbn":"ISBN:978-0441172719","#,
            r#""byline":"Dune by Frank Herbert","reviews":[{"id":"rev-b1","rating":5,"#,
            r#""book":{"id":"b1","byline":"Dune by Frank Herbert"}}]},"#,
            r#""books":[{"id":"b2","byline":"SPQR by Mary Beard"}],"#,
            r#""featuredReview":{"id":"featured","book":{"title":"SPQR","isbn":"ISBN:978-0871404237","byline":"SPQR by Mary Beard"}}}}"#,
        )
    );

    // Federation `_entities` resolves `Book` via schema-first `#[entity]` and
    // serves its code-first `byline` field.
    tester
        .query(
            "query($r: [_Any!]!) {
                _entities(representations: $r) {
                    ... on Book { id title byline }
                }
            }",
        )
        .variables_json(r#"{"r":[{"__typename":"Book","id":"b1"}]}"#)
        .execute()
        .await
        .assert_ok()
        .assert_data(
            r#"{"_entities":[{"id":"b1","title":"Dune","byline":"Dune by Frank Herbert"}]}"#,
        );
}

#[test]
fn duplicate_type_in_sdl_and_code_first_is_rejected() {
    // Without `.external_type::<Book>()`, `BookReview` causes `Book` to be
    // emitted by code-first in addition to `CATALOG_SDL`.
    let code_first = Schema::builder()
        .disable_federation_link()
        .extend_object(BookCodeFirstExt)
        .extend_object(CatalogQueryExt)
        .build();

    let err = Server::builder()
        .sdl_named("catalog.graphql", CATALOG_SDL)
        .register((Isbn::register_scalar, CatalogResolvers))
        .register(code_first)
        .build()
        .expect_err("duplicate type definition must fail loudly");
    let msg = err.to_string();
    assert!(
        msg.contains("There can be only one type named \"Book\""),
        "unexpected error: {msg}"
    );
}
