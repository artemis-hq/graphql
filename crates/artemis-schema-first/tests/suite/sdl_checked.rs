//! Valid code checked against `tests/fixtures/library.graphql` at compile
//! time (every macro with `schema = ...`) compiles and serves the schema.
//! The failing cases are in `tests/ui`.

// Async test resolvers exercise the async registration paths without
// awaiting anything.
#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unnecessary_wraps
)]

use std::sync::Arc;

use artemis_schema_first::{Enum, InputObject, Scalar, SimpleObject, entity, resolvers};
use artemis_server::{Error, Id, Request, Server, Value};

const SCHEMA: &str = include_str!("../fixtures/library.graphql");

#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(schema = "tests/fixtures/library.graphql")]
enum Genre {
    ScienceFiction,
    Poetry,
    History,
}

#[derive(InputObject)]
#[graphql(schema = "tests/fixtures/library.graphql")]
struct BookFilter {
    title_contains: Option<String>,
    limit: i64,
}

#[derive(InputObject)]
#[graphql(schema = "tests/fixtures/library.graphql")]
struct BookInput {
    title: String,
    genre: Genre,
    published: Option<DateTime>,
    pages: i32,
}

/// Seconds since the epoch, passed through as an integer.
#[derive(Scalar, Debug, Clone, Copy)]
#[graphql(schema = "tests/fixtures/library.graphql")]
struct DateTime(i64);

#[derive(SimpleObject, Clone)]
#[graphql(schema = "tests/fixtures/library.graphql", resolvers = "author")]
struct Book {
    id: String,
    title: String,
    genre: Genre,
    published: Option<DateTime>,
    #[graphql(skip)]
    author_id: String,
}

#[derive(SimpleObject, Clone)]
#[graphql(schema = "tests/fixtures/library.graphql")]
struct Author {
    id: String,
    name: String,
}

struct Shelf {
    books: Vec<(String, String, Genre)>,
}

fn make_book(id: &str, title: &str, genre: Genre) -> Book {
    Book {
        id: id.to_owned(),
        title: title.to_owned(),
        genre,
        published: None,
        author_id: "a1".to_owned(),
    }
}

struct Library;

#[resolvers(schema = "tests/fixtures/library.graphql")]
impl Library {
    #[query]
    fn book(id: String, #[data] shelf: &Shelf) -> Option<Book> {
        shelf
            .books
            .iter()
            .find(|(i, ..)| *i == id)
            .map(|(i, t, g)| make_book(i, t, *g))
    }

    #[query]
    async fn books(
        first: i64,
        genre: Option<Genre>,
        filter: Option<BookFilter>,
        #[data] shelf: Arc<Shelf>,
    ) -> Result<Vec<Book>, Error> {
        let limit = filter.as_ref().map_or(first, |f| f.limit.min(first));
        let contains = filter.and_then(|f| f.title_contains);
        Ok(shelf
            .books
            .iter()
            .filter(|(_, t, g)| {
                genre.is_none_or(|want| *g == want)
                    && contains.as_ref().is_none_or(|c| t.contains(c.as_str()))
            })
            .take(usize::try_from(limit).unwrap_or(0))
            .map(|(i, t, g)| make_book(i, t, *g))
            .collect())
    }

    #[query]
    fn count(#[data] shelf: &Shelf) -> i32 {
        i32::try_from(shelf.books.len()).unwrap_or(i32::MAX)
    }

    #[query]
    fn titles(#[data] shelf: &Shelf) -> Vec<String> {
        shelf.books.iter().map(|(_, t, _)| t.clone()).collect()
    }

    #[query]
    fn rating(id: String) -> Option<f64> {
        (id == "b1").then_some(4.5)
    }

    #[mutation]
    fn add_book(input: BookInput) -> Book {
        assert!(input.pages > 0);
        Book {
            published: input.published,
            ..make_book("new", &input.title, input.genre)
        }
    }

    #[resolver(Book)]
    fn author(#[parent] book: &Book) -> Author {
        Author {
            id: book.author_id.clone(),
            name: "Frank".into(),
        }
    }

    #[entity(Book)]
    fn book_ref(id: String, #[data] shelf: &Shelf) -> Option<Book> {
        Self::book(id, shelf)
    }
}

#[entity(Author, schema = "tests/fixtures/library.graphql")]
fn author_ref(id: String) -> Author {
    Author {
        id,
        name: "Ursula".into(),
    }
}

#[derive(Clone)]
struct BookLoader;

impl artemis_dataloader::BatchLoader for BookLoader {
    type Key = String;
    type Value = Book;
    type Error = std::convert::Infallible;

    async fn load_batch(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashMap<String, Book>, Self::Error> {
        Ok(keys
            .iter()
            .map(|id| (id.clone(), make_book(id, "Loaded", Genre::ScienceFiction)))
            .collect())
    }
}

#[derive(InputObject)]
struct AuthorKey {
    id: String,
}

struct CheckedEntities;

#[resolvers(schema = "tests/fixtures/library.graphql")]
#[entity(Book, key = "id", loader = BookLoader)]
impl CheckedEntities {
    #[entity(Author, batch)]
    fn authors(keys: Vec<AuthorKey>) -> Vec<Author> {
        keys.into_iter()
            .map(|k| Author {
                id: k.id,
                name: "Octavia".into(),
            })
            .collect()
    }
}

struct CheckedKeyProjection;

#[resolvers(schema = "tests/fixtures/library.graphql")]
#[entity(Author, from_representation)]
impl CheckedKeyProjection {
    #[entity_key(Book, loader = BookLoader)]
    fn book_key(id: String) -> Option<String> {
        (!id.is_empty()).then_some(id)
    }
}

#[test]
fn checked_declarative_and_batch_entities_compile_and_run() {
    let server = Server::builder()
        .sdl(SCHEMA)
        .loader(BookLoader)
        .query("book", |_| Ok(Value::Null))
        .query("books", |_| Ok(Vec::<Value>::new()))
        .query("count", |_| Ok(0))
        .query("titles", |_| Ok(Vec::<String>::new()))
        .query("rating", |_| Ok(Value::Null))
        .mutation("addBook", |_| Ok(make_book("x", "X", Genre::History)))
        .resolver("Book", "author", |_| {
            Ok(Author {
                id: "a1".into(),
                name: "A".into(),
            })
        })
        .register(CheckedEntities)
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let res = rt
        .block_on(server.execute(Request::new(
            r#"{ _entities(representations: [{ __typename: "Book", id: "b1" }, { __typename: "Author", id: "a1" }]) { ... on Book { title } ... on Author { name } } }"#,
        )))
        .to_json_string();
    assert_eq!(
        res,
        r#"{"data":{"_entities":[{"title":"Loaded"},{"name":"Octavia"}]}}"#
    );

    let server2 = Server::builder()
        .sdl(SCHEMA)
        .loader(BookLoader)
        .query("book", |_| Ok(Value::Null))
        .query("books", |_| Ok(Vec::<Value>::new()))
        .query("count", |_| Ok(0))
        .query("titles", |_| Ok(Vec::<String>::new()))
        .query("rating", |_| Ok(Value::Null))
        .mutation("addBook", |_| Ok(make_book("x", "X", Genre::History)))
        .resolver("Book", "author", |_| {
            Ok(Author {
                id: "a1".into(),
                name: "A".into(),
            })
        })
        .register(CheckedKeyProjection)
        .build()
        .unwrap();
    let res2 = rt
        .block_on(server2.execute(Request::new(
            r#"{ _entities(representations: [{ __typename: "Book", id: "b2" }, { __typename: "Author", id: "a2" }]) { ... on Book { title } ... on Author { id } } }"#,
        )))
        .to_json_string();
    assert_eq!(
        res2,
        r#"{"data":{"_entities":[{"title":"Loaded"},{"id":"a2"}]}}"#
    );
}

#[test]
fn checked_code_serves_the_schema() {
    let server = Server::builder()
        .sdl(SCHEMA)
        .app_data(Shelf {
            books: vec![
                ("b1".into(), "Dune".into(), Genre::ScienceFiction),
                ("b2".into(), "Odes".into(), Genre::Poetry),
            ],
        })
        .register((Library, register_author_ref))
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let run = |q: &str| {
        rt.block_on(server.execute(Request::new(q)))
            .to_json_string()
    };
    assert_eq!(
        run(
            r#"{ book(id: "b1") { title author { name } } books(genre: POETRY) { id } count titles rating(id: "b1") }"#
        ),
        r#"{"data":{"book":{"title":"Dune","author":{"name":"Frank"}},"books":[{"id":"b2"}],"count":2,"titles":["Dune","Odes"],"rating":4.5}}"#
    );
    assert_eq!(
        run(r#"{ books(filter: { titleContains: "u", limit: 5 }) { title } }"#),
        r#"{"data":{"books":[{"title":"Dune"}]}}"#
    );
    assert_eq!(
        run(
            r#"mutation { addBook(input: { title: "Kindred", genre: HISTORY, published: 5, pages: 3 }) { title genre published } }"#
        ),
        r#"{"data":{"addBook":{"title":"Kindred","genre":"HISTORY","published":5}}}"#
    );
    assert_eq!(
        run(
            r#"{ _entities(representations: [{ __typename: "Book", id: "b2" }, { __typename: "Author", id: "a9" }]) { ... on Book { title } ... on Author { name } } }"#
        ),
        r#"{"data":{"_entities":[{"title":"Odes"},{"name":"Ursula"}]}}"#
    );
}

#[derive(SimpleObject, Clone)]
#[graphql(name = "Author", schema = "tests/fixtures/library.graphql")]
struct IdAuthor {
    id: Id,
    name: String,
}

#[derive(InputObject)]
#[graphql(name = "BookFilter", schema = "tests/fixtures/library.graphql")]
struct U32BookFilter {
    title_contains: Option<String>,
    limit: u32,
}

#[derive(InputObject)]
struct IdAuthorKey {
    id: Id,
}

#[derive(Clone)]
struct IdAuthorLoader;

impl artemis_dataloader::BatchLoader for IdAuthorLoader {
    type Key = Id;
    type Value = IdAuthor;
    type Error = std::convert::Infallible;

    async fn load_batch(
        &self,
        keys: &[Id],
    ) -> Result<std::collections::HashMap<Id, IdAuthor>, Self::Error> {
        Ok(keys
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    IdAuthor {
                        id: id.clone(),
                        name: format!("Author {id}"),
                    },
                )
            })
            .collect())
    }
}

struct IdAndIntResolvers;

#[resolvers(schema = "tests/fixtures/library.graphql")]
#[entity(Author, key = "id", loader = IdAuthorLoader)]
impl IdAndIntResolvers {
    #[query]
    fn book(id: Id) -> Option<Value> {
        Some(Value::object([
            ("id", Value::from(id)),
            ("title", Value::from("IdBook")),
            ("genre", Value::Enum("HISTORY".into())),
        ]))
    }

    #[query]
    fn books(first: usize, filter: Option<U32BookFilter>) -> Vec<Value> {
        let count = filter.map_or(first, |f| {
            let _ = f.title_contains;
            usize::try_from(f.limit).unwrap_or(0).min(first)
        });
        let _ = count;
        Vec::new()
    }

    #[query]
    fn count() -> u32 {
        42
    }

    #[query]
    fn titles() -> Vec<String> {
        Vec::new()
    }

    #[query]
    fn rating(id: Id) -> Option<f64> {
        (id == "b1").then_some(4.5)
    }

    #[mutation]
    fn add_book(input: BookInput) -> Value {
        let _ = input;
        Value::empty_object()
    }

    #[resolver(Book)]
    fn author(#[parent("id")] id: Id) -> IdAuthor {
        IdAuthor {
            id,
            name: "FromId".into(),
        }
    }

    #[entity(Book)]
    fn book_entity(id: Id) -> Value {
        Value::object([
            ("id", Value::from(id)),
            ("title", Value::from("EntityId")),
            ("genre", Value::Enum("POETRY".into())),
        ])
    }
}

#[test]
fn id_and_u32_work_across_all_checked_macro_positions() {
    let server = Server::builder()
        .sdl(SCHEMA)
        .loader(IdAuthorLoader)
        .register(IdAndIntResolvers)
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let run = |q: &str| {
        rt.block_on(server.execute(Request::new(q)))
            .to_json_string()
    };
    assert_eq!(
        run(r#"{ book(id: "b1") { id author { id name } } count rating(id: "b1") }"#),
        r#"{"data":{"book":{"id":"b1","author":{"id":"b1","name":"FromId"}},"count":42,"rating":4.5}}"#
    );
    assert_eq!(
        run("{ books(first: 2, filter: { limit: 5 }) { id } }"),
        r#"{"data":{"books":[]}}"#
    );
    assert!(
        run("{ books(first: 2, filter: { limit: -1 }) { id } }")
            .contains("expected non-negative Int, found Int")
    );
    assert_eq!(
        run(
            r#"{ _entities(representations: [{ __typename: "Author", id: "a7" }, { __typename: "Book", id: "b9" }]) { ... on Author { id name } ... on Book { id title } } }"#
        ),
        r#"{"data":{"_entities":[{"id":"a7","name":"Author a7"},{"id":"b9","title":"EntityId"}]}}"#
    );
    // InputObject with Id field works too.
    let key = <IdAuthorKey as artemis_server::FromValue>::from_value(&Value::object([(
        "id",
        Value::Int(42),
    )]))
    .unwrap();
    assert_eq!(key.id, "42");
}

// ===========================================================================
// Typed SDL checking (custom scalars, user-defined types, `#[graphql(unchecked)]`)
// and unified schema-first `#[derive(Union)]` / `#[derive(Interface)]`
// ===========================================================================

mod typed_union_interface {
    use std::borrow::Cow;

    use artemis_schema_first::{
        Enum, InputObject, Interface, Scalar, SimpleObject, Union, resolvers,
    };
    use artemis_server::schema::{GraphQLType, OutputType, TypeRegistry};
    use artemis_server::stream::{Iter, Stream, iter};
    use artemis_server::{Error, FromValue, Id, IntoValue, Request, Server, Value};

    const TYPED_SCHEMA: &str = include_str!("../fixtures/typed_sdl.graphql");

    #[derive(Scalar, Debug, Clone, Copy, PartialEq, Eq)]
    #[graphql(schema = "tests/fixtures/typed_sdl.graphql")]
    struct DateTime(i64);

    #[derive(Scalar, Debug, Clone, PartialEq, Eq)]
    #[graphql(schema = "tests/fixtures/typed_sdl.graphql")]
    struct Decimal(String);

    /// Output-only custom scalar (implements `GraphQLType` + `OutputType`, NOT `InputType`).
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct RichText(String);

    impl IntoValue for RichText {
        fn into_value(self) -> Value {
            Value::String(self.0)
        }
    }

    impl GraphQLType for RichText {
        const SDL_TYPE_NAME: Option<&'static str> = Some("RichText");

        fn type_name() -> Cow<'static, str> {
            Cow::Borrowed("RichText")
        }

        fn register(_registry: &mut TypeRegistry) {}
    }

    impl OutputType for RichText {}

    #[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
    #[graphql(schema = "tests/fixtures/typed_sdl.graphql")]
    enum Genre {
        ScienceFiction,
        Poetry,
        History,
    }

    #[derive(SimpleObject, Clone)]
    #[graphql(
        name = "Book",
        schema = "tests/fixtures/typed_sdl.graphql",
        resolvers = "author"
    )]
    struct CatalogBook {
        id: Id,
        title: String,
        price: Decimal,
        published: Option<DateTime>,
        genre: Genre,
        summary: Option<RichText>,
        #[graphql(skip)]
        author_name: String,
    }

    #[derive(SimpleObject, Clone)]
    #[graphql(name = "Author", schema = "tests/fixtures/typed_sdl.graphql")]
    struct CatalogAuthor {
        id: Id,
        name: String,
    }

    #[derive(Union, Clone)]
    #[graphql(schema = "tests/fixtures/typed_sdl.graphql")]
    enum SearchResult {
        Book(CatalogBook),
        Author(CatalogAuthor),
    }

    /// Pure schema-first `#[derive(Interface)]` (no `#[graphql(field(...))]` needed).
    #[derive(Interface, Clone)]
    #[graphql(schema = "tests/fixtures/typed_sdl.graphql")]
    enum Node {
        Book(CatalogBook),
        Author(CatalogAuthor),
    }

    /// `#[derive(Interface)]` with `#[graphql(field(...))]` declarations checked against SDL.
    #[derive(Interface, Clone)]
    #[graphql(
        name = "Node",
        schema = "tests/fixtures/typed_sdl.graphql",
        field(name = "id", ty = "Id"),
        field(
            name = "label",
            ty = "String",
            arg(name = "uppercase", ty = "Option<bool>")
        )
    )]
    #[allow(dead_code)]
    enum CheckedFieldsNode {
        Book(CatalogBook),
        Author(CatalogAuthor),
    }

    #[derive(InputObject)]
    #[graphql(name = "BookFilter", schema = "tests/fixtures/typed_sdl.graphql")]
    struct CatalogBookFilter {
        title_contains: Option<String>,
        genre: Option<Genre>,
        max_price: Option<Decimal>,
    }

    /// Custom `IntoValue`-only type without `GraphQLType` (opted out via `#[graphql(unchecked)]`).
    #[derive(Clone)]
    struct RawCustomAuthor {
        id: String,
        name: String,
    }

    impl IntoValue for RawCustomAuthor {
        fn into_value(self) -> Value {
            Value::object([
                ("id", Value::from(self.id)),
                ("name", Value::from(self.name)),
            ])
        }
    }

    /// Custom `FromValue`-only type without `GraphQLType` (opted out via `#[graphql(unchecked)]`).
    struct RawRichTextArg(String);

    impl FromValue for RawRichTextArg {
        fn from_value(value: &Value) -> Result<Self, Error> {
            String::from_value(value).map(Self)
        }
    }

    /// `SimpleObject` with `#[graphql(unchecked)]` field (custom `IntoValue` without `GraphQLType`).
    #[derive(SimpleObject)]
    #[graphql(name = "Book", schema = "tests/fixtures/typed_sdl.graphql")]
    #[allow(dead_code)]
    struct UncheckedFieldBook {
        id: String,
        title: String,
        price: Decimal,
        published: Option<DateTime>,
        genre: Genre,
        summary: Option<RichText>,
        #[graphql(unchecked)]
        author: RawCustomAuthor,
    }

    /// `InputObject` with `#[graphql(unchecked)]` field (custom `FromValue` without `GraphQLType`).
    #[derive(InputObject)]
    #[graphql(name = "RichTextInput", schema = "tests/fixtures/typed_sdl.graphql")]
    #[allow(dead_code)]
    struct UncheckedRichTextInput {
        #[graphql(unchecked)]
        body: RawRichTextArg,
    }

    fn sample_book() -> CatalogBook {
        CatalogBook {
            id: Id::from("b1"),
            title: "Dune".into(),
            price: Decimal("19.99".into()),
            published: Some(DateTime(1_965)),
            genre: Genre::ScienceFiction,
            summary: Some(RichText("<b>Spice</b>".into())),
            author_name: "Frank Herbert".into(),
        }
    }

    fn sample_author() -> CatalogAuthor {
        CatalogAuthor {
            id: Id::from("a1"),
            name: "Frank Herbert".into(),
        }
    }

    struct CatalogResolvers;

    #[resolvers(schema = "tests/fixtures/typed_sdl.graphql")]
    impl CatalogResolvers {
        #[query]
        fn search(filter: Option<CatalogBookFilter>) -> Vec<SearchResult> {
            let mut results = vec![
                SearchResult::Book(sample_book()),
                SearchResult::Author(sample_author()),
            ];
            if let Some(f) = filter {
                if let Some(needle) = f.title_contains {
                    results.retain(|item| match item {
                        SearchResult::Book(b) => b.title.contains(&needle),
                        SearchResult::Author(_) => false,
                    });
                }
                if let Some(want_genre) = f.genre {
                    results.retain(|item| match item {
                        SearchResult::Book(b) => b.genre == want_genre,
                        SearchResult::Author(_) => false,
                    });
                }
                if let Some(max_p) = f.max_price {
                    let _ = max_p;
                }
            }
            results
        }

        #[query]
        fn nodes() -> Vec<Node> {
            vec![Node::Book(sample_book()), Node::Author(sample_author())]
        }

        /// Concrete object implementing `Node` is accepted directly for an interface field.
        #[query]
        fn node(id: Id) -> Option<CatalogBook> {
            (id == "b1").then(sample_book)
        }

        #[query]
        fn book(id: Id) -> Option<CatalogBook> {
            (id == "b1").then(sample_book)
        }

        #[query]
        #[graphql(unchecked)]
        fn author(id: Id) -> Option<RawCustomAuthor> {
            (id == "a1").then(|| RawCustomAuthor {
                id: id.into_inner(),
                name: "Frank Herbert".into(),
            })
        }

        #[query]
        fn render(#[graphql(unchecked)] body: RawRichTextArg) -> RichText {
            RichText(format!("<p>{}</p>", body.0))
        }

        #[query(stream)]
        fn books_stream() -> impl Stream<Item = CatalogBook> + Send + 'static {
            iter([sample_book()])
        }

        #[subscription]
        fn book_added() -> Iter<std::vec::IntoIter<CatalogBook>> {
            iter(vec![sample_book()])
        }

        #[resolver(Book.author)]
        fn book_author(#[parent] book: &CatalogBook) -> CatalogAuthor {
            CatalogAuthor {
                id: Id::from("a1"),
                name: book.author_name.clone(),
            }
        }

        #[resolver(Book.label)]
        fn book_label(#[parent] book: &CatalogBook, uppercase: Option<bool>) -> String {
            if uppercase.unwrap_or(false) {
                book.title.to_uppercase()
            } else {
                book.title.clone()
            }
        }

        #[resolver(Author.label)]
        fn author_label(#[parent] author: &CatalogAuthor, uppercase: Option<bool>) -> String {
            if uppercase.unwrap_or(false) {
                author.name.to_uppercase()
            } else {
                author.name.clone()
            }
        }
    }

    #[test]
    fn schema_first_union_interface_custom_scalars_and_unchecked_execute() {
        let server = Server::builder()
            .sdl(TYPED_SCHEMA)
            .register(CatalogResolvers)
            .build()
            .expect("valid schema-first server with Union and Interface");

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let run = |q: &str| {
            rt.block_on(server.execute(Request::new(q)))
                .to_json_string()
        };

        // Union query with `__typename`, inline fragments, custom scalars, and nested resolver.
        assert_eq!(
            run(
                r"{ search { __typename ... on Book { id title price published genre summary author { name } } ... on Author { id name } } }"
            ),
            concat!(
                r#"{"data":{"search":["#,
                r#"{"__typename":"Book","id":"b1","title":"Dune","price":"19.99","published":1965,"genre":"SCIENCE_FICTION","summary":"<b>Spice</b>","author":{"name":"Frank Herbert"}},"#,
                r#"{"__typename":"Author","id":"a1","name":"Frank Herbert"}"#,
                r#"]}}"#,
            )
        );

        // Union query filtered with typed InputObject containing custom scalar `Decimal` and enum `Genre`.
        assert_eq!(
            run(
                r#"{ search(filter: { titleContains: "Du", genre: SCIENCE_FICTION, maxPrice: "25.00" }) { __typename ... on Book { title } } }"#
            ),
            r#"{"data":{"search":[{"__typename":"Book","title":"Dune"}]}}"#
        );

        // Interface query with shared interface fields, arguments, `__typename`, and inline fragments.
        assert_eq!(
            run(
                r"{ nodes { __typename id label(uppercase: true) ... on Book { title } ... on Author { name } } }"
            ),
            concat!(
                r#"{"data":{"nodes":["#,
                r#"{"__typename":"Book","id":"b1","label":"DUNE","title":"Dune"},"#,
                r#"{"__typename":"Author","id":"a1","label":"FRANK HERBERT","name":"Frank Herbert"}"#,
                r#"]}}"#,
            )
        );

        // Interface-typed field returning concrete implementing `SimpleObject`.
        assert_eq!(
            run(r#"{ node(id: "b1") { __typename id ... on Book { title } } }"#),
            r#"{"data":{"node":{"__typename":"Book","id":"b1","title":"Dune"}}}"#
        );

        // Output-only custom scalar + `#[graphql(unchecked)]` return and argument escape hatches.
        assert_eq!(
            run(r#"{ author(id: "a1") { id name } render(body: "hello") booksStream { title } }"#),
            r#"{"data":{"author":{"id":"a1","name":"Frank Herbert"},"render":"<p>hello</p>","booksStream":[{"title":"Dune"}]}}"#
        );
    }
}

/// `Self` in derived field types and `#[resolvers]` return types: the
/// compile-time SDL assertions are nested `const` items, which cannot name
/// `Self` directly (E0401), so the macros substitute the concrete type.
mod self_references {
    use artemis_schema_first::{SimpleObject, resolvers};
    use artemis_server::{Request, Server};

    #[derive(SimpleObject, Clone)]
    #[graphql(schema = "tests/fixtures/self_ref.graphql")]
    struct Category {
        name: String,
        parent: Option<Box<Self>>,
        children: Vec<Self>,
    }

    #[resolvers(schema = "tests/fixtures/self_ref.graphql")]
    impl Category {
        #[query]
        fn root() -> Option<Self> {
            Some(Self {
                name: "root".into(),
                parent: None,
                children: vec![Self {
                    name: "leaf".into(),
                    parent: None,
                    children: Vec::new(),
                }],
            })
        }
    }

    #[test]
    fn self_typed_fields_and_returns_are_checked() {
        let server = Server::builder()
            .sdl(include_str!("../fixtures/self_ref.graphql"))
            .register(Category {
                name: String::new(),
                parent: None,
                children: Vec::new(),
            })
            .build()
            .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let res = rt
            .block_on(server.execute(Request::new(
                "{ root { name parent { name } children { name } } }",
            )))
            .to_json_string();
        assert_eq!(
            res,
            r#"{"data":{"root":{"name":"root","parent":null,"children":[{"name":"leaf"}]}}}"#
        );
    }
}

/// `#[rep]` on `#[entity]`, `#[entity(batch)]`, and `#[entity_key]` stays sound
/// under compile-time SDL checking (`schema = ...`).
mod typed_rep_sdl_checked {
    use std::collections::HashMap;

    use artemis_schema_first::{Representation as DeriveRepresentation, resolvers};
    use artemis_server::{Request, Server};

    use super::{Author, Book, Genre, SCHEMA, make_book};

    #[derive(DeriveRepresentation)]
    struct IdRep {
        id: String,
    }

    #[derive(Clone)]
    struct CheckedAuthorLoader;

    impl artemis_dataloader::BatchLoader for CheckedAuthorLoader {
        type Key = String;
        type Value = Author;
        type Error = std::convert::Infallible;

        async fn load_batch(
            &self,
            keys: &[String],
        ) -> Result<HashMap<String, Author>, Self::Error> {
            Ok(keys
                .iter()
                .map(|id| {
                    (
                        id.clone(),
                        Author {
                            id: id.clone(),
                            name: format!("Author {id}"),
                        },
                    )
                })
                .collect())
        }
    }

    struct RepEntities;

    #[resolvers(schema = "tests/fixtures/library.graphql")]
    impl RepEntities {
        #[entity(Book)]
        fn book(#[rep] key: IdRep) -> Book {
            make_book(&key.id, "TypedBook", Genre::ScienceFiction)
        }

        #[entity_key(Author, loader = CheckedAuthorLoader)]
        fn author_key(#[rep] key: IdRep) -> String {
            key.id
        }
    }

    struct RepBatchEntities;

    #[resolvers(schema = "tests/fixtures/library.graphql")]
    impl RepBatchEntities {
        #[entity(Book, batch)]
        fn books(#[rep] keys: Vec<IdRep>) -> Vec<Book> {
            keys.into_iter()
                .map(|k| make_book(&k.id, "BatchTypedBook", Genre::History))
                .collect()
        }

        #[entity(Author)]
        fn author(#[rep] key: IdRep) -> Author {
            Author {
                id: key.id,
                name: "SingleTypedAuthor".into(),
            }
        }
    }

    #[test]
    fn rep_param_works_with_compile_time_sdl_checks() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let build_with =
            |reg: fn(artemis_server::ServerBuilder) -> artemis_server::ServerBuilder| {
                let mut b = Server::builder()
                    .sdl(SCHEMA)
                    .loader(CheckedAuthorLoader)
                    .query("book", |_| Ok(artemis_server::Value::Null))
                    .query("books", |_| Ok(Vec::<artemis_server::Value>::new()))
                    .query("count", |_| Ok(0))
                    .query("titles", |_| Ok(Vec::<String>::new()))
                    .query("rating", |_| Ok(artemis_server::Value::Null))
                    .mutation("addBook", |_| Ok(make_book("x", "X", Genre::History)))
                    .resolver("Book", "author", |_| {
                        Ok(Author {
                            id: "a1".into(),
                            name: "A".into(),
                        })
                    });
                b = reg(b);
                b.build().unwrap()
            };

        let s1 = build_with(|b| b.register(RepEntities));
        let r1 = rt
            .block_on(s1.execute(Request::new(
                r#"{ _entities(representations: [{ __typename: "Book", id: "b1" }, { __typename: "Author", id: "a1" }]) { ... on Book { title } ... on Author { name } } }"#,
            )))
            .to_json_string();
        assert_eq!(
            r1,
            r#"{"data":{"_entities":[{"title":"TypedBook"},{"name":"Author a1"}]}}"#
        );

        let s2 = build_with(|b| b.register(RepBatchEntities));
        let r2 = rt
            .block_on(s2.execute(Request::new(
                r#"{ _entities(representations: [{ __typename: "Book", id: "b2" }, { __typename: "Author", id: "a2" }]) { ... on Book { title } ... on Author { name } } }"#,
            )))
            .to_json_string();
        assert_eq!(
            r2,
            r#"{"data":{"_entities":[{"title":"BatchTypedBook"},{"name":"SingleTypedAuthor"}]}}"#
        );
    }
}
