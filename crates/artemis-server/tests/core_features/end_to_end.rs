//! End to end: a realistic `reviews` subgraph built by hand with the
//! runtime API — multi-file SDL, application state, request auth,
//! dataloaders, a custom scalar, a directive, error mapping, entities —
//! executing queries, mutations and `_entities`.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::{data, run, v};
use artemis_core::FieldResolver;
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::{
    DirectiveSite, Error, FieldError, MapResult, Request, Server, ToFieldError, Value, codes,
};

const SCHEMA: &str = r#"
extend schema
  @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@external", "@shareable"])

directive @trim on FIELD_DEFINITION

scalar Rating

type Query {
  review(id: ID!): Review
  reviews(first: Int = 10): [Review!]!
  me: User
}

type Mutation {
  addReview(input: ReviewInput!): Review!
  deleteReview(id: ID!): Boolean!
}

input ReviewInput {
  productUpc: String!
  body: String!
  rating: Rating!
}
"#;

const TYPES: &str = r#"
type Review @key(fields: "id") {
  id: ID!
  body: String! @trim
  rating: Rating!
  author: User!
  product: Product!
}

type User @key(fields: "id") {
  id: ID!
  username: String!
  reviews: [Review!]!
}

type Product @key(fields: "upc") {
  upc: String!
  reviews: [Review!]!
  averageRating: Float
}
"#;

#[derive(Clone, Debug)]
struct ReviewRow {
    id: i64,
    author: i64,
    product: String,
    body: String,
    rating: i64,
}

impl ReviewRow {
    fn to_value(&self) -> Value {
        Value::object([
            ("id", Value::from(self.id.to_string())),
            ("body", Value::from(self.body.as_str())),
            ("rating", Value::Int(self.rating)),
            ("authorId", Value::Int(self.author)),
            ("productUpc", Value::from(self.product.as_str())),
        ])
    }
}

/// The subgraph's "database" (application data).
struct Db {
    reviews: Mutex<Vec<ReviewRow>>,
    users: HashMap<i64, &'static str>,
    next_id: AtomicUsize,
    user_queries: AtomicUsize,
}

impl Db {
    fn seeded() -> Self {
        let reviews = vec![
            ReviewRow {
                id: 1,
                author: 1,
                product: "TABLE".into(),
                body: "  Sturdy.  ".into(),
                rating: 5,
            },
            ReviewRow {
                id: 2,
                author: 2,
                product: "TABLE".into(),
                body: "Wobbly".into(),
                rating: 2,
            },
            ReviewRow {
                id: 3,
                author: 1,
                product: "CHAIR".into(),
                body: "Comfy".into(),
                rating: 4,
            },
        ];
        Self {
            reviews: Mutex::new(reviews),
            users: HashMap::from([(1, "ada"), (2, "grace")]),
            next_id: AtomicUsize::new(4),
            user_queries: AtomicUsize::new(0),
        }
    }
}

/// The authenticated caller (request data, set by the transport).
struct Viewer(i64);

#[derive(Debug)]
enum ReviewError {
    NotFound(String),
    NotYours,
}

impl fmt::Display for ReviewError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ReviewError {}

impl ToFieldError for ReviewError {
    fn to_field_error(&self) -> FieldError {
        match self {
            Self::NotFound(id) => FieldError::new(format!("Review {id} not found"))
                .with_extension("code", Value::from(codes::NOT_FOUND)),
            Self::NotYours => FieldError::new("You can only delete your own reviews")
                .with_extension("code", Value::from(codes::FORBIDDEN)),
        }
    }
}

/// Users by id, batched.
#[derive(Clone)]
struct UserLoader(Arc<Db>);

impl BatchLoader for UserLoader {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        ids: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        self.0.user_queries.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(ids
            .iter()
            .filter_map(|id| {
                self.0.users.get(id).map(|name| {
                    (
                        *id,
                        Value::object([
                            ("id", Value::from(id.to_string())),
                            ("username", Value::from(*name)),
                        ]),
                    )
                })
            })
            .collect()))
    }
}

fn rating(v: &Value) -> Result<Value, Error> {
    match v.as_i64() {
        Some(r @ 1..=5) => Ok(Value::Int(r)),
        _ => {
            Err(Error::new("Rating must be an integer from 1 to 5")
                .with_code(codes::BAD_USER_INPUT))
        }
    }
}

#[allow(clippy::unnecessary_wraps)] // must match the DirectiveWiring signature
fn trim(
    _: &DirectiveSite<'_>,
    next: Arc<dyn FieldResolver>,
) -> Result<Arc<dyn FieldResolver>, String> {
    Ok(Arc::new(MapResult::new(next, |r| {
        r.map(|v| match v {
            Value::String(s) => Value::String(s.trim().to_owned()),
            other => other,
        })
    })))
}

fn reviews_where(db: &Db, pred: impl Fn(&ReviewRow) -> bool) -> Vec<Value> {
    db.reviews
        .lock()
        .unwrap()
        .iter()
        .filter(|r| pred(r))
        .map(ReviewRow::to_value)
        .collect()
}

#[allow(clippy::too_many_lines)]
fn subgraph(db: &Arc<Db>) -> Server {
    let loader_db = Arc::clone(db);
    Server::builder()
        .sdl_named("schema.graphql", SCHEMA)
        .sdl_named("types.graphql", TYPES)
        .app_data_arc(Arc::clone(db))
        .loader_factory(move || DataLoader::new(UserLoader(Arc::clone(&loader_db))))
        .scalar("Rating", rating, rating)
        .directive("trim", trim)
        .map_error_impl::<ReviewError>()
        // Queries
        .query("review", |ctx| {
            let id: String = ctx.arg("id")?;
            let db = ctx.data::<Db>()?;
            Ok(reviews_where(db, |r| r.id.to_string() == id).pop())
        })
        .query("reviews", |ctx| {
            let first: usize = ctx.arg("first")?;
            let db = ctx.data::<Db>()?;
            Ok(reviews_where(db, |_| true)
                .into_iter()
                .take(first)
                .collect::<Vec<_>>())
        })
        .query("me", |ctx| {
            let viewer = ctx.data_opt::<Viewer>().map(|v| v.0);
            let users = ctx.loader::<UserLoader>()?;
            Ok(async move {
                match viewer {
                    Some(id) => Ok(users.load(id).await?),
                    None => Err(Error::new("Not signed in").with_code(codes::UNAUTHENTICATED)),
                }
            })
        })
        // Mutations
        .mutation("addReview", |ctx| {
            let viewer = ctx
                .data_opt::<Viewer>()
                .ok_or_else(|| Error::new("Not signed in").with_code(codes::UNAUTHENTICATED))?;
            let input = ctx
                .arg_value("input")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let db = ctx.data::<Db>()?;
            let row = ReviewRow {
                id: i64::try_from(db.next_id.fetch_add(1, Ordering::SeqCst))?,
                author: viewer.0,
                product: input
                    .get("productUpc")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                body: input
                    .get("body")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                rating: input
                    .get("rating")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            };
            let value = row.to_value();
            db.reviews.lock().unwrap().push(row);
            Ok(value)
        })
        .mutation("deleteReview", |ctx| {
            let id: String = ctx.arg("id")?;
            let db = ctx.data::<Db>()?;
            let viewer = ctx.data_opt::<Viewer>().map(|v| v.0);
            let mut reviews = db.reviews.lock().unwrap();
            let pos = reviews
                .iter()
                .position(|r| r.id.to_string() == id)
                .ok_or(ReviewError::NotFound(id))?;
            if Some(reviews[pos].author) != viewer {
                return Err(ReviewError::NotYours.into());
            }
            reviews.remove(pos);
            Ok(true)
        })
        // Fields
        .resolver("Review", "author", |ctx| {
            let users = ctx.loader::<UserLoader>()?;
            let author = ctx.parent_field::<i64>("authorId")?;
            Ok(async move { Ok(users.load(author).await?) })
        })
        .resolver("Review", "product", |ctx| {
            Ok(Value::object([(
                "upc",
                ctx.parent_field_value("productUpc")
                    .cloned()
                    .unwrap_or(Value::Null),
            )]))
        })
        .resolver("User", "reviews", |ctx| {
            let id: String = ctx.parent_field("id")?;
            let db = ctx.data::<Db>()?;
            Ok(reviews_where(db, |r| r.author.to_string() == id))
        })
        .resolver("Product", "reviews", |ctx| {
            let upc: String = ctx.parent_field("upc")?;
            let db = ctx.data::<Db>()?;
            Ok(reviews_where(db, |r| r.product == upc))
        })
        .resolver("Product", "averageRating", |ctx| {
            let upc: String = ctx.parent_field("upc")?;
            let db = ctx.data::<Db>()?;
            let reviews = db.reviews.lock().unwrap();
            let ratings: Vec<i64> = reviews
                .iter()
                .filter(|r| r.product == upc)
                .map(|r| r.rating)
                .collect();
            #[allow(clippy::cast_precision_loss)]
            Ok((!ratings.is_empty())
                .then(|| ratings.iter().sum::<i64>() as f64 / ratings.len() as f64))
        })
        // Entities
        .entity("Review", |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let db = ctx.data::<Db>()?;
            Ok(reviews_where(db, |r| r.id.to_string() == id).pop())
        })
        .entity_loader_with_key::<UserLoader>("User", |rep| {
            rep.get("id").and_then(Value::as_str)?.parse().ok()
        })
        .entity_from_representation("Product")
        .build()
        .unwrap_or_else(|e| panic!("reviews subgraph should build:\n{e}"))
}

#[test]
fn queries() {
    let db = Arc::new(Db::seeded());
    let server = subgraph(&db);
    assert_eq!(
        data(
            &server,
            Request::new(
                "{ reviews { id body rating author { username } product { upc averageRating } } }"
            )
        ),
        concat!(
            r#"{"reviews":[{"id":"1","body":"Sturdy.","rating":5,"author":{"username":"ada"},"product":{"upc":"TABLE","averageRating":3.5}},"#,
            r#"{"id":"2","body":"Wobbly","rating":2,"author":{"username":"grace"},"product":{"upc":"TABLE","averageRating":3.5}},"#,
            r#"{"id":"3","body":"Comfy","rating":4,"author":{"username":"ada"},"product":{"upc":"CHAIR","averageRating":4}}]}"#
        )
    );
    // Three authors (two distinct) in one batch.
    assert_eq!(db.user_queries.load(Ordering::SeqCst), 1);

    assert_eq!(
        data(
            &server,
            Request::new("{ me { username reviews { id } } }").data(Viewer(1))
        ),
        r#"{"me":{"username":"ada","reviews":[{"id":"1"},{"id":"3"}]}}"#
    );
    let anonymous = run(&server, Request::new("{ me { username } }"));
    assert_eq!(
        anonymous.errors[0].extensions.get("code"),
        Some(&Value::from(codes::UNAUTHENTICATED))
    );
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ review(id: "9") { id } reviews(first: 1) { id } }"#)
        ),
        r#"{"review":null,"reviews":[{"id":"1"}]}"#
    );
}

#[test]
fn mutations_run_serially_and_map_errors() {
    let db = Arc::new(Db::seeded());
    let server = subgraph(&db);
    let response = data(
        &server,
        Request::new(
            r#"mutation($r: Rating!) {
                first: addReview(input: { productUpc: "LAMP", body: "Bright", rating: $r }) { id rating author { username } }
                second: addReview(input: { productUpc: "LAMP", body: "  Dim  ", rating: 1 }) { id body product { averageRating } }
            }"#,
        )
        .variable("r", 5)
        .data(Viewer(2)),
    );
    assert_eq!(
        response,
        concat!(
            r#"{"first":{"id":"4","rating":5,"author":{"username":"grace"}},"#,
            r#""second":{"id":"5","body":"Dim","product":{"averageRating":3}}}"#
        )
    );

    // A scalar rejects bad input before anything runs.
    let bad = run(
        &server,
        Request::new(
            r#"mutation { addReview(input: { productUpc: "X", body: "", rating: 9 }) { id } }"#,
        )
        .data(Viewer(1)),
    );
    assert_eq!(bad.data, None);
    assert!(
        bad.errors[0].message.contains("from 1 to 5"),
        "{:?}",
        bad.errors
    );

    // Domain errors map through ToFieldError.
    let not_found = run(
        &server,
        Request::new(r#"mutation { deleteReview(id: "42") }"#).data(Viewer(1)),
    );
    assert_eq!(not_found.errors[0].message, "Review 42 not found");
    let forbidden = run(
        &server,
        Request::new(r#"mutation { deleteReview(id: "2") }"#).data(Viewer(1)),
    );
    assert_eq!(
        forbidden.errors[0].extensions.get("code"),
        Some(&Value::from(codes::FORBIDDEN))
    );
    assert_eq!(
        data(
            &server,
            Request::new(r#"mutation { deleteReview(id: "2") }"#).data(Viewer(2))
        ),
        r#"{"deleteReview":true}"#
    );
    assert_eq!(db.reviews.lock().unwrap().len(), 4);
}

#[test]
fn entities() {
    let db = Arc::new(Db::seeded());
    let server = subgraph(&db);
    let json = data(
        &server,
        Request::new(
            "query($r: [_Any!]!) { _entities(representations: $r) { __typename \
             ... on Review { body author { username } } \
             ... on User { username } \
             ... on Product { upc reviews { rating } } } }",
        )
        .variable(
            "r",
            v(r#"[
                { __typename: "User", id: "2" },
                { __typename: "Review", id: "1" },
                { __typename: "Product", upc: "CHAIR" },
                { __typename: "User", id: "1" },
                { __typename: "User", id: "99" }
            ]"#),
        ),
    );
    assert_eq!(
        json,
        concat!(
            r#"{"_entities":[{"__typename":"User","username":"grace"},"#,
            r#"{"__typename":"Review","body":"Sturdy.","author":{"username":"ada"}},"#,
            r#"{"__typename":"Product","upc":"CHAIR","reviews":[{"rating":4}]},"#,
            r#"{"__typename":"User","username":"ada"},"#,
            "null]}"
        )
    );
    // The User entities (3 keys) were one batch; the Review's author was
    // already cached by then.
    assert_eq!(db.user_queries.load(Ordering::SeqCst), 1);

    let sdl = server.service_sdl().unwrap();
    assert!(sdl.contains("directive @trim on FIELD_DEFINITION"), "{sdl}");
    assert!(sdl.contains("type Product @key(fields: \"upc\")"), "{sdl}");
}
